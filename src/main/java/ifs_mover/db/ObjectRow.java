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
package ifs_mover.db;

import java.util.ArrayList;
import java.util.List;

import com.amazonaws.services.s3.model.ObjectListing;
import com.amazonaws.services.s3.model.S3ObjectSummary;
import com.amazonaws.services.s3.model.S3VersionSummary;
import com.amazonaws.services.s3.model.VersionListing;

import ifs_mover.MoveData;

/** 옮길 객체 목록(JOB_<id>_OBJECTS·_RERUN_OBJECTS)의 한 줄. 목록을 만드는 쪽(S3·파일·Swift)이 채운다. */
public final class ObjectRow {
	public final String path;
	public final boolean isFile;
	public final String mtime;
	public final long size;
	public final String versionId;
	public final String etag;
	public final String multipartInfo;
	public final boolean isDelete;
	public final boolean isLatest;

	public ObjectRow(String path, boolean isFile, String mtime, long size, String versionId, String etag, boolean isDelete, boolean isLatest) {
		this(path, isFile, mtime, size, versionId, etag, null, isDelete, isLatest);
	}

	public ObjectRow(String path, boolean isFile, String mtime, long size, String versionId, String etag, String multipartInfo, boolean isDelete, boolean isLatest) {
		this.path = path;
		this.isFile = isFile;
		this.mtime = mtime;
		this.size = size;
		this.versionId = (versionId == null || versionId.isEmpty()) ? null : versionId;
		this.etag = (etag == null || etag.isEmpty()) ? null : etag;
		this.multipartInfo = (multipartInfo == null || multipartInfo.isEmpty()) ? null : multipartInfo;
		this.isDelete = isDelete;
		this.isLatest = isLatest;
	}

	public static ObjectRow file(String path, boolean isFile, String mtime, long size) {
		return new ObjectRow(path, isFile, mtime, size, null, null, false, false);
	}

	private static boolean isDirectoryKey(String key) {
		return key.charAt(key.length() - 1) == '/';
	}

	public static List<ObjectRow> of(ObjectListing listing) {
		List<ObjectRow> rows = new ArrayList<ObjectRow>(listing.getObjectSummaries().size());
		for (S3ObjectSummary s : listing.getObjectSummaries()) {
			rows.add(new ObjectRow(s.getKey(), !isDirectoryKey(s.getKey()), String.valueOf(s.getLastModified().getTime()),
					s.getSize(), null, s.getETag(), false, false));
		}
		return rows;
	}

	public static List<ObjectRow> of(VersionListing listing) {
		List<ObjectRow> rows = new ArrayList<ObjectRow>(listing.getVersionSummaries().size());
		for (S3VersionSummary s : listing.getVersionSummaries()) {
			rows.add(new ObjectRow(s.getKey(), !isDirectoryKey(s.getKey()), String.valueOf(s.getLastModified().getTime()),
					s.getSize(), s.getVersionId(), s.getETag(), s.isDeleteMarker(), s.isLatest()));
		}
		return rows;
	}

	public static List<ObjectRow> of(List<MoveData> list) {
		List<ObjectRow> rows = new ArrayList<ObjectRow>(list.size());
		for (MoveData d : list) {
			rows.add(new ObjectRow(d.getPath(), !isDirectoryKey(d.getPath()), d.getmTime(), d.getSize(), null, d.getETag(), false, false));
		}
		return rows;
	}
}
