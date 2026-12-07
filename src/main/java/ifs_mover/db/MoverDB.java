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

import java.util.HashMap;
import java.util.List;

import ifs_mover.Config;
import ifs_mover.IMOptions;
import ifs_mover.MoveData;

/**
 * ifs_mover 의 job·객체 목록 저장소.
 *
 * 모든 메서드는 실패하면 MoverDbException 을 던진다. "없음"은 null·-1·빈 Map 처럼 돌려주는 값으로 알리고,
 * DB 오류를 그런 값으로 바꾸지 않는다. 다시 시도는 Utils.getDBInstance() 가 돌려주는 감싼 객체가 한다.
 *
 * 테이블: JOB(job 하나에 한 줄), JOB_<id>_OBJECTS(옮길 목록), JOB_<id>_RERUN_OBJECTS(rerun 목록),
 * JOB_<id>_TARGET_OBJECTS(target 에 이미 있는 객체, target sync 때만).
 * object_state : 1 옮길 것, 2 옮기는 중, 3 끝(옮김·skip·삭제), 4 실패.
 */
public interface MoverDB {
	public static final String MOVE_OBJECTS_TABLE_COLUMN_OBJECT_STATE = "object_state";
	public static final String MOVE_OBJECTS_TABLE_COLUMN_MTIME = "mtime";
	public static final String MOVE_OBJECTS_TABLE_COLUMN_ETAG = "etag";

	public static final String JOB_TABLE_COLUMN_JOB_ID = "job_id";
	public static final String JOB_TABLE_COLUMN_JOB_STATE = "job_state";
	public static final String JOB_TABLE_COLUMN_PID = "pid";
	public static final String JOB_TABLE_COLUMN_REQUEST_ID = "request_id";
	public static final String JOB_TABLE_COLUMN_JOB_TYPE = "job_type";
	public static final String JOB_TABLE_COLUMN_SOURCE_POINT = "source_point";
	public static final String JOB_TABLE_COLUMN_TARGET_POINT = "target_point";
	public static final String JOB_TABLE_COLUMN_OBJECTS_COUNT = "objects_count";
	public static final String JOB_TABLE_COLUMN_OBJECTS_SIZE = "objects_size";
	public static final String JOB_TABLE_COLUMN_MOVED_OBJECTS_COUNT = "moved_objects_count";
	public static final String JOB_TABLE_COLUMN_MOVED_OBJECTS_SIZE = "moved_objects_size";
	public static final String JOB_TABLE_COLUMN_FAILED_COUNT = "failed_count";
	public static final String JOB_TABLE_COLUMN_FAILED_SIZE = "failed_size";
	public static final String JOB_TABLE_COLUMN_SKIP_OBJECTS_COUNT = "skip_objects_count";
	public static final String JOB_TABLE_COLUMN_SKIP_OBJECTS_SIZE = "skip_objects_size";
	public static final String JOB_TABLE_COLUMN_DELETE_OBJECT_COUNT = "delete_objects_count";
	public static final String JOB_TABLE_COLUMN_DELETE_OBJECT_SIZE = "delete_objects_size";
	public static final String JOB_TABLE_COLUMN_START = "start";
	public static final String JOB_TABLE_COLUMN_END = "end";
	public static final String JOB_TABLE_COLUMN_ERROR_DESC = "error_desc";

	// --- 초기화·job ---
	public void init(String dbUrl, String dbPort, String dbName, String userName, String passwd, int poolSize);
	/** JOB 행을 넣고 DB 가 순서대로 준 job_id 를 돌려준다. requestId 는 ifsmoverRest 의 요청 uuid(없으면 null). */
	public long createJob(String requestId, String pid, String select, Config sourceConfig, Config targetConfig);
	public String getRequestId(String jobId);
	public void updateJobState(String jobId, IMOptions.WORK_TYPE type);
	public void insertErrorJob(String jobId, String msg);
	public void updateJobStart(String jobId);
	/** 끝난 시각을 적고 pid 를 0 으로 지운다. */
	public void updateJobEnd(String jobId);
	/** rerun 을 시작할 때 카운터를 모두 0 으로 되돌린다. */
	public void updateJobRerun(String jobId);
	public void setProcessId(String jobId, String pid);
	/** 없으면 null. */
	public String getProcessId(String jobId);
	/** 없으면 null. */
	public String getJobType(String jobId);
	/** 없으면 -1. */
	public int getJobState(String jobId);

	// --- 테이블 ---
	public void createMoveObjectTable(String jobId);
	public void createRerunObjectTable(String jobId);
	public void createTargetObjectTable(String jobId);
	public boolean isExistMoveTable(String jobId);
	public boolean isExistRerunTable(String jobId);
	public void dropMoveObjectTable(String jobId);
	public void dropRerunObjectTable(String jobId);
	/** rerun 이 끝난 job 을 다시 rerun 할 때: JOB_<id>_RERUN_OBJECTS 를 JOB_<id>_OBJECTS 로 바꾼다(OBJECTS 는 먼저 지운다). */
	public void renameTable(String jobId);

	// --- 목록 만들기 ---
	/**
	 * 객체들을 목록에 넣고 JOB 의 objects_count·objects_size 를 더한다. 한 트랜잭션이라 둘 다 되거나 둘 다 안 된다.
	 * rerun 이면 JOB_<id>_RERUN_OBJECTS 에 넣는다.
	 */
	public void addObjects(String jobId, boolean rerun, List<ObjectRow> rows);
	/** target 에 있는 객체를 넣는다(같은 path·version_id 면 덮어쓴다). */
	public void addTargetObjects(String jobId, List<ObjectRow> rows);

	// rerun(S3·파일·Swift 공통): 새 목록 JOB_<id>_RERUN_OBJECTS 를 지난 목록 JOB_<id>_OBJECTS 와 비교한다.
	/** 지난번에 옮긴(object_state = 3) 객체와 path·mtime 이 같으면 skip. */
	public void updateSkipRerun(String jobId);
	/** skip 된 개수·크기를 JOB 의 skip 카운터에 더한다. */
	public void infoSkipRerun(String jobId);
	/** 지난 목록에만 있는 객체를 삭제 대상(isdelete = 1)으로 rerun 목록에 넣는다. */
	public void checkDeleteObjectsForReRun(String jobId);
	public void deleteRerunTableForDeletedObjects(String jobId);

	// --- 옮기기 ---
	public long getMaxSequence(String jobId, boolean rerun);
	/** sequence 가 (from, from + limit] 인 행. */
	public List<MoveData> getObjects(String jobId, boolean rerun, long from, long limit);
	/** 옮긴 결과: 객체 상태(3 또는 4)와 JOB 의 moved·failed 카운터를 한 트랜잭션으로 바꾼다. */
	public void updateJobResult(String jobId, boolean success, String path, String versionId, long size, boolean rerun);
	/** target 과 같아서 건너뜀: 객체 상태 3, skip_check = 1, JOB 의 skip 카운터를 한 트랜잭션으로. */
	public void updateSkipObject(String jobId, String path, String versionId, long size, boolean rerun);
	/** 삭제 마커를 옮김: 객체 상태 3 과 JOB 의 delete 카운터를 한 트랜잭션으로. */
	public void updateDeleted(String jobId, String path, String versionId, long size, boolean rerun);
	public boolean compareObject(String jobId, String path, String etag);
	public boolean compareObject(String jobId, String path, long size);
	public boolean isExistObject(String jobId, String path);

	// --- status ---
	public List<HashMap<String, Object>> status();
	public List<HashMap<String, Object>> status(String jobId);
	public List<HashMap<String, Object>> status(String srcBucket, String dstBucket);
	public List<HashMap<String, Object>> statusSrcBucket(String bucket);
	public List<HashMap<String, Object>> statusDstBucket(String bucket);
}
