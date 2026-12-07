/*
* Copyright (c) 2021 PSPACE, inc. KSAN Development Team ksan@pspace.co.kr
* ifsmover is a suite of free software: you can redistribute it and/or modify it under the terms of
* the GNU General Public License as published by the Free Software Foundation, either version 
* 3 of the License.  See LICENSE for details
*
* 본 프로그램 및 관련 소스코드, 문서 등 모든 자료는 있는 그대로 제공이 됩니다.
* KSAN 프로젝트의 개발자 및 개발사는 이 프로그램을 사용한 결과에 따른 어떠한 책임도 지지 않습니다.
* KSAN 개발팀은 사전 공지, 허락, 동의 없이 KSAN 개발에 관련된 모든 결과물에 대한 LICENSE 방식을 변경 할 권리가 있습니다.
*/
package ifs_mover.repository;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.List;

import org.apache.commons.io.FilenameUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.model.AccessControlList;
import com.amazonaws.services.s3.model.ObjectMetadata;
import com.amazonaws.services.s3.model.ServerSideEncryptionConfiguration;
import com.amazonaws.services.s3.model.Tag;

import ifs_mover.Config;
import ifs_mover.SyncMode;
import ifs_mover.Utils;
import ifs_mover.JobFailure;
import ifs_mover.db.ObjectRow;

public class IfsFile implements Repository {
    private static final int LIST_BATCH = 1000;
    private static final Logger logger = LoggerFactory.getLogger(IfsFile.class);
    private String jobId;
    private boolean isSource;
    private Config  config;
	private String errCode;
	private String errMessage;
    private String path;

    IfsFile(String jobId) {
        this.jobId = jobId;
    }

    @Override
    public void setConfig(Config config, boolean isSource) {  
        this.config = config;
        this.isSource = isSource;
    }

    @Override
    public int check(String type) {
        path = config.getMountPoint() + config.getPrefix();
			
        File dir = new File(path);
        if (dir.exists()) {
            if (!dir.isDirectory()) {
                errCode = "";
                errMessage = "mountpoint(" + path + ") is not directory.";
                return FILE_PATH_NOT_DIR;
            }
        } else {
            errCode = "";
            errMessage = "mountpoint is not exist.";
            return FILE_PATH_NOT_EXIST;
        }
        return NO_ERROR;
    }

    @Override
    public int init(String type) {
        path = config.getMountPoint() + config.getPrefix();
			
        File dir = new File(path);
        if (dir.exists()) {
            if (!dir.isDirectory()) {
                errCode = "";
                errMessage = "mountpoint(" + path + ") is not directory.";
                return FILE_PATH_NOT_DIR;
            }
        } else {
            errCode = "";
            errMessage = "mountpoint is not exist.";
            return FILE_PATH_NOT_EXIST;
        }
        return NO_ERROR;
    }

    @Override
    public void makeObjectList(boolean isRerun, boolean targetVersioning) {
        // rerun 도 S3 와 같다: 새 목록을 JOB_<id>_RERUN_OBJECTS 에 넣고 지난 목록과 path·mtime 으로 비교한다
        // (ObjectMover.init 의 updateSkipRerun·checkDeleteObjectsForReRun).
        // 예전 rerun 은 지난 목록(JOB_<id>_OBJECTS)을 skip_check = 1 로 고쳤는데, rerun 은 RERUN 목록만 읽고
        // skip_check = 1 인 객체는 건너뛰어서 새 파일·바뀐 파일이 옮겨지지 않았다.
        List<ObjectRow> rows = new ArrayList<ObjectRow>();
        objectList(path, isRerun, rows);
        Utils.getDBInstance().addObjects(jobId, isRerun, rows);
    }

    private void flushIfFull(boolean isRerun, List<ObjectRow> rows) {
        if (rows.size() >= LIST_BATCH) {
            Utils.getDBInstance().addObjects(jobId, isRerun, new ArrayList<ObjectRow>(rows));
            rows.clear();
        }
    }

    private void objectList(String dirPath, boolean isRerun, List<ObjectRow> rows) {
        File dir = new File(dirPath);
		File[] files = dir.listFiles();
		if (files == null) {
			logger.warn("cannot list directory : {}", dirPath);
			return;
		}

		for (int i = 0; i < files.length; i++) {
			Path path = Paths.get(files[i].getPath());
			String filePath = FilenameUtils.separatorsToSystem(files[i].getPath());
			if (files[i].isDirectory()) {
				rows.add(ObjectRow.file(filePath, false, "-", 0));
				flushIfFull(isRerun, rows);
				if (!Files.isSymbolicLink(path)) {
					objectList(files[i].getPath(), isRerun, rows);
				}
				continue;
			}

			String mtime;
			try {
				BasicFileAttributes attr = Files.readAttributes(path, BasicFileAttributes.class);
				if (Files.isReadable(path)) {
					mtime = attr.lastModifiedTime().toString();
				} else {
					logger.warn("unreadable file : {}", files[i].getPath());
					mtime = "";
				}
			} catch (IOException e) {
				if (!files[i].exists()) {
					logger.warn("deleted : {}", files[i].getPath());
					continue;
				}
				mtime = "";
			}
			rows.add(ObjectRow.file(filePath, true, mtime, files[i].length()));
			flushIfFull(isRerun, rows);
		}
    }

    @Override
    public boolean isVersioning() {
        return false;
    }

    @Override
    public List<String> getBucketList() {
        return null;
    }

    @Override
    public boolean createBuckets(List<String> list) {
        // not support     
        return false;   
    }

    @Override
    public String getErrCode() {
        return errCode;
    }

    @Override
    public String getErrMessage() {
        return errMessage;
    }

    @Override
    public String setPrefix(String path) {
        String newPath = path;
        return newPath;
    }

    @Override
    public String setTargetPrefix(String path) {
        String newPath = path.replace('\\', '/');
        newPath = newPath.replace('\\', '/');
        String str = config.getMountPoint() + config.getPrefix();
        newPath = newPath.substring(str.length());
        if (newPath.startsWith("/")) {
            newPath = newPath.substring(1);
        }

        return newPath;
    }

    @Override
    public ObjectData getObject(String path) {
        ObjectData data = new ObjectData();
        File file = new File(path);
        data.setFile(file);
        data.setSize(file.length());
        return data;
    }

    @Override
    public ObjectData getObject(AmazonS3 client, String bucket, String key, String versionId) {
        return null;
    }

    @Override
    public ObjectData getObject(AmazonS3 client, String bucket, String key, String versionId, long start, long end) {
        return null;
    }

    @Override
    public String getVersioningStatus() {
        // TODO Auto-generated method stub
        return null;
    }

    @Override
    public ObjectMetadata getMetadata(AmazonS3 client, String bucket, String key, String versionId) {
        // TODO Auto-generated method stub
        return null;
    }

    @Override
    public ObjectData getObject(AmazonS3 client, String bucket, String key, String versionId, long start) {
        // TODO Auto-generated method stub
        return null;
    }

    @Override
    public void makeTargetObjectList(boolean targetVersioning) {
        // TODO Auto-generated method stub
        
    }

    @Override
    public boolean isTargetSync() {
        // TODO Auto-generated method stub
        return false;
    }

    @Override
    public SyncMode getTargetSyncMode() {
        // TODO Auto-generated method stub
        return SyncMode.UNKNOWN;
    }

    @Override
    public AccessControlList getAcl(AmazonS3 client, String bucket, String key, String versionId) {
        // TODO Auto-generated method stub
        return null;
    }

    @Override
    public List<Tag> getTagging(AmazonS3 client, String bucket, String key, String versionId) {
        // TODO Auto-generated method stub
        return null;
    }

    @Override
    public AmazonS3 createS3Clients() {
        // TODO Auto-generated method stub
        throw new UnsupportedOperationException("Unimplemented method 'createS3Clients'");
    }

    @Override
    public void setBucketEncryption(ServerSideEncryptionConfiguration encryption) {
        // TODO Auto-generated method stub
        throw new UnsupportedOperationException("Unimplemented method 'setBucketEncryption'");
    }

    @Override
    public ServerSideEncryptionConfiguration getBucketEncryption() {
        // TODO Auto-generated method stub
        throw new UnsupportedOperationException("Unimplemented method 'getBucketEncryption'");
    }

    @Override
    public String getBucketPolicy() {
        // TODO Auto-generated method stub
        throw new UnsupportedOperationException("Unimplemented method 'getBucketPolicy'");
    }

    @Override
    public void makeObjectList(boolean isRerun, boolean targetVersioning, String inventoryFileName) {
        // TODO Auto-generated method stub
        throw new UnsupportedOperationException("Unimplemented method 'makeObjectList'");
    }
}
