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

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import ifs_mover.Config;
import ifs_mover.IMOptions;
import ifs_mover.MoveData;

/**
 * MoverDB 의 JDBC 구현. MariaDB·PostgreSQL·SQLite 가 같은 SQL 을 쓰고, 다른 부분은 Dialect 가 맡는다.
 *
 * - 모든 값은 바인딩한다. 테이블 이름에 들어가는 job_id 는 숫자인지 확인한 뒤 붙인다.
 * - 값이 없으면 NULL 을 넣는다. (예전 MariaDB 구현은 java.sql.Types.NULL 을 넣어 '0' 이 저장됐다.
 *   읽는 쪽은 null 과 "0" 을 모두 "없음"으로 처리하므로 예전 테이블도 그대로 쓸 수 있다.)
 * - 객체 상태와 JOB 카운터를 같이 바꾸는 일은 한 트랜잭션으로 한다. 다시 시도해도 카운터가 두 번 더해지지 않는다.
 * - 실패는 MoverDbException 으로 알린다.
 */
public class JdbcMoverDB implements MoverDB {
	private static final Logger logger = LoggerFactory.getLogger(JdbcMoverDB.class);

	private static final int JOB_STATE_ERROR = 10;
	private static final long INIT_CONNECT_TIMEOUT_MS = 30000;
	// 예전 MariaDB JOB 테이블의 error_desc 는 VARCHAR(512)다.
	private static final int ERROR_DESC_MAX = 500;
	private static final String IFS_FILE = "file";

	private static final String OBJECTS = "_OBJECTS";
	private static final String RERUN_OBJECTS = "_RERUN_OBJECTS";
	private static final String TARGET_OBJECTS = "_TARGET_OBJECTS";

	private static final String OBJECT_COLUMNS = "path, isfile, size, object_state, mtime, version_id, etag, multipart_info, isdelete, islatest, skip_check";
	private static final String WHERE_PATH_VERSION = " WHERE path = ? AND version_id = ?";
	private static final String WHERE_PATH_VERSION_NULL = " WHERE path = ? AND version_id IS NULL";

	private final Dialect dialect;
	private HikariDataSource ds;

	private interface RowReader<T> {
		T read(ResultSet rs) throws SQLException;
	}

	private interface Work<T> {
		T run(Connection conn) throws SQLException;
	}

	public JdbcMoverDB(Dialect dialect) {
		this.dialect = dialect;
	}

	// ---------------------------------------------------------------------------------------------
	// 도구
	// ---------------------------------------------------------------------------------------------

	private static String table(String jobId, String suffix) {
		return "JOB_" + jobIdNumber(jobId) + suffix;
	}

	// 테이블 이름에 붙는 job_id 는 바인딩할 수 없는 자리라 숫자만 허용한다. DB 오류가 아니라 다시 시도하지 않는다.
	private static long jobIdNumber(String jobId) {
		if (jobId == null || jobId.isEmpty()) {
			throw new IllegalArgumentException("job_id is empty");
		}
		for (int i = 0; i < jobId.length(); i++) {
			if (!Character.isDigit(jobId.charAt(i))) {
				throw new IllegalArgumentException("job_id is not a number : " + jobId);
			}
		}
		return Long.parseLong(jobId);
	}

	private static boolean isEmpty(String s) {
		return s == null || s.isEmpty();
	}

	private static void bind(PreparedStatement pstmt, Object... params) throws SQLException {
		for (int i = 0; i < params.length; i++) {
			if (params[i] == null) {
				pstmt.setNull(i + 1, java.sql.Types.VARCHAR);
			} else {
				pstmt.setObject(i + 1, params[i]);
			}
		}
	}

	private static int update(Connection conn, String sql, Object... params) throws SQLException {
		try (PreparedStatement pstmt = conn.prepareStatement(sql)) {
			bind(pstmt, params);
			return pstmt.executeUpdate();
		}
	}

	private <T> T withConnection(String operation, Work<T> work) {
		try (Connection conn = ds.getConnection()) {
			return work.run(conn);
		} catch (SQLException e) {
			throw new MoverDbException(operation, e);
		}
	}

	private <T> T inTransaction(String operation, Work<T> work) {
		return withConnection(operation, conn -> {
			conn.setAutoCommit(false);
			try {
				T result = work.run(conn);
				conn.commit();
				return result;
			} catch (SQLException | RuntimeException e) {
				conn.rollback();
				throw e;
			} finally {
				conn.setAutoCommit(true);
			}
		});
	}

	private void update(String operation, String sql, Object... params) {
		withConnection(operation, conn -> update(conn, sql, params));
	}

	// DDL 은 executeUpdate 대신 execute 로 한다(SQLite 드라이버는 ALTER TABLE 에 executeUpdate 를 쓰면 실패한다).
	private static void ddl(Connection conn, String sql) throws SQLException {
		try (java.sql.Statement stmt = conn.createStatement()) {
			stmt.execute(sql);
		}
	}

	private void ddl(String operation, String sql) {
		withConnection(operation, conn -> {
			ddl(conn, sql);
			return null;
		});
	}

	private <T> T queryOne(String operation, String sql, RowReader<T> reader, Object... params) {
		return withConnection(operation, conn -> {
			try (PreparedStatement pstmt = conn.prepareStatement(sql)) {
				bind(pstmt, params);
				try (ResultSet rs = pstmt.executeQuery()) {
					return rs.next() ? reader.read(rs) : null;
				}
			}
		});
	}

	// path(+version_id) 조건. versionId 가 비어 있으면 version_id IS NULL.
	private static String wherePath(String versionId) {
		return isEmpty(versionId) ? WHERE_PATH_VERSION_NULL : WHERE_PATH_VERSION;
	}

	private static Object[] params(Object[] head, String path, String versionId) {
		boolean hasVersion = !isEmpty(versionId);
		Object[] all = new Object[head.length + (hasVersion ? 2 : 1)];
		System.arraycopy(head, 0, all, 0, head.length);
		all[head.length] = path;
		if (hasVersion) {
			all[head.length + 1] = versionId;
		}
		return all;
	}

	private int updateObject(Connection conn, String table, String set, String path, String versionId, Object... setParams) throws SQLException {
		return update(conn, "UPDATE " + table + " SET " + set + wherePath(versionId), params(setParams, path, versionId));
	}

	private static String objectsTable(String jobId, boolean rerun) {
		return table(jobId, rerun ? RERUN_OBJECTS : OBJECTS);
	}

	private static final String ADD_JOB_COUNTERS = "UPDATE JOB SET objects_count = objects_count + ?, objects_size = objects_size + ? WHERE job_id = ?";

	// ---------------------------------------------------------------------------------------------
	// 초기화·job
	// ---------------------------------------------------------------------------------------------

	@Override
	public void init(String dbUrl, String dbPort, String dbName, String userName, String passwd, int poolSize) {
		try {
			HikariConfig config = dialect.poolConfig(dbUrl, dbPort, dbName, userName, passwd, poolSize);
			config.setPoolName("ifsmover");
			// 시작할 때 첫 접속이 실패해도 30초까지 다시 해 본다(DB 재시작, pgbouncer 가 실패를 잠깐 기억하는 동안 등).
			config.setInitializationFailTimeout(INIT_CONNECT_TIMEOUT_MS);
			ds = new HikariDataSource(config);
		} catch (SQLException | RuntimeException e) {
			throw new MoverDbException("connect to " + dialect.name(), e);
		}
		withConnection("create JOB table", conn -> {
			dialect.createJobTable(conn);
			return null;
		});
		logger.info("db : {}", dialect.name());
	}

	@Override
	public long createJob(String requestId, String pid, String select, Config sourceConfig, Config targetConfig) {
		String sourcePoint = IFS_FILE.compareToIgnoreCase(select) == 0
				? sourceConfig.getMountPoint() + sourceConfig.getPrefix()
				: sourceConfig.getBucket();
		String sql = "INSERT INTO JOB (request_id, pid, job_type, source_point, target_point, start) VALUES (?, ?, ?, ?, ?, " + dialect.nowText() + ")";
		return withConnection("createJob", conn -> {
			try (PreparedStatement pstmt = conn.prepareStatement(sql, new String[] { JOB_TABLE_COLUMN_JOB_ID })) {
				bind(pstmt, requestId, Integer.parseInt(pid), select, sourcePoint, targetConfig.getBucket());
				pstmt.executeUpdate();
				try (ResultSet rs = pstmt.getGeneratedKeys()) {
					if (rs.next()) {
						return rs.getLong(1);
					}
				}
			}
			throw new SQLException("INSERT INTO JOB did not return job_id");
		});
	}

	@Override
	public String getRequestId(String jobId) {
		return queryOne("getRequestId", "SELECT request_id FROM JOB WHERE job_id = ?", rs -> rs.getString(1), jobIdNumber(jobId));
	}

	@Override
	public void updateJobState(String jobId, IMOptions.WORK_TYPE type) {
		int state;
		switch (type) {
		case MOVE:
			state = 1;
			break;
		case COMPLETE:
			state = 4;
			break;
		case STOP:
			state = 5;
			break;
		case REMOVE:
			state = 6;
			break;
		case RERUN:
			state = 7;
			break;
		case RERUN_MOVE:
			state = 8;
			break;
		default:
			return;
		}
		update("updateJobState", "UPDATE JOB SET job_state = ? WHERE job_id = ?", state, jobIdNumber(jobId));
	}

	@Override
	public void insertErrorJob(String jobId, String msg) {
		String desc = msg == null ? null : (msg.length() > ERROR_DESC_MAX ? msg.substring(0, ERROR_DESC_MAX) : msg);
		update("insertErrorJob", "UPDATE JOB SET job_state = ?, error_desc = ? WHERE job_id = ?", JOB_STATE_ERROR, desc, jobIdNumber(jobId));
	}

	@Override
	public void updateJobStart(String jobId) {
		update("updateJobStart", "UPDATE JOB SET start = " + dialect.nowText() + " WHERE job_id = ?", jobIdNumber(jobId));
	}

	// 끝난 job 의 pid 를 0 으로 지운다. 남겨 두면 OS 가 그 pid 를 다른 프로세스에 다시 줬을 때 stop·rerun 이 그 프로세스를 가리킨다.
	@Override
	public void updateJobEnd(String jobId) {
		update("updateJobEnd", "UPDATE JOB SET " + dialect.quote("end") + " = " + dialect.nowText() + ", pid = 0 WHERE job_id = ?", jobIdNumber(jobId));
	}

	@Override
	public void updateJobRerun(String jobId) {
		update("updateJobRerun", "UPDATE JOB SET objects_count = 0, objects_size = 0, moved_objects_count = 0, moved_objects_size = 0,"
				+ " failed_count = 0, failed_size = 0, skip_objects_count = 0, skip_objects_size = 0,"
				+ " delete_objects_count = 0, delete_objects_size = 0, error_desc = NULL WHERE job_id = ?", jobIdNumber(jobId));
	}

	@Override
	public void setProcessId(String jobId, String pid) {
		update("setProcessId", "UPDATE JOB SET pid = ? WHERE job_id = ?", Integer.parseInt(pid), jobIdNumber(jobId));
	}

	@Override
	public String getProcessId(String jobId) {
		Integer pid = queryOne("getProcessId", "SELECT pid FROM JOB WHERE job_id = ?", rs -> rs.getInt(1), jobIdNumber(jobId));
		return pid == null ? null : String.valueOf(pid);
	}

	@Override
	public String getJobType(String jobId) {
		String type = queryOne("getJobType", "SELECT job_type FROM JOB WHERE job_id = ?", rs -> rs.getString(1), jobIdNumber(jobId));
		return type == null ? null : type.trim();
	}

	@Override
	public int getJobState(String jobId) {
		Integer state = queryOne("getJobState", "SELECT job_state FROM JOB WHERE job_id = ?", rs -> rs.getInt(1), jobIdNumber(jobId));
		return state == null ? -1 : state;
	}

	// ---------------------------------------------------------------------------------------------
	// 테이블
	// ---------------------------------------------------------------------------------------------

	@Override
	public void createMoveObjectTable(String jobId) {
		String t = table(jobId, OBJECTS);
		withConnection("create " + t, conn -> {
			dialect.createObjectTable(conn, t);
			return null;
		});
	}

	@Override
	public void createRerunObjectTable(String jobId) {
		String t = table(jobId, RERUN_OBJECTS);
		withConnection("create " + t, conn -> {
			dialect.createObjectTable(conn, t);
			return null;
		});
	}

	@Override
	public void createTargetObjectTable(String jobId) {
		String t = table(jobId, TARGET_OBJECTS);
		withConnection("create " + t, conn -> {
			dialect.createTargetTable(conn, t);
			return null;
		});
	}

	@Override
	public boolean isExistMoveTable(String jobId) {
		String t = table(jobId, OBJECTS);
		return withConnection("isExistMoveTable", conn -> dialect.tableExists(conn, t));
	}

	@Override
	public boolean isExistRerunTable(String jobId) {
		String t = table(jobId, RERUN_OBJECTS);
		return withConnection("isExistRerunTable", conn -> dialect.tableExists(conn, t));
	}

	@Override
	public void dropMoveObjectTable(String jobId) {
		ddl("dropMoveObjectTable", "DROP TABLE IF EXISTS " + table(jobId, OBJECTS));
	}

	@Override
	public void dropRerunObjectTable(String jobId) {
		ddl("dropRerunObjectTable", "DROP TABLE IF EXISTS " + table(jobId, RERUN_OBJECTS));
	}

	@Override
	public void renameTable(String jobId) {
		String from = table(jobId, RERUN_OBJECTS);
		String to = table(jobId, OBJECTS);
		withConnection("renameTable", conn -> {
			ddl(conn, "ALTER TABLE " + from + " RENAME TO " + to);
			dialect.afterRename(conn, from, to);
			return null;
		});
	}

	// ---------------------------------------------------------------------------------------------
	// 목록 만들기
	// ---------------------------------------------------------------------------------------------

	@Override
	public void addObjects(String jobId, boolean rerun, List<ObjectRow> rows) {
		if (rows.isEmpty()) {
			return;
		}
		String sql = "INSERT INTO " + objectsTable(jobId, rerun)
				+ " (path, object_state, isfile, mtime, size, version_id, etag, multipart_info, isdelete, islatest) VALUES (?, 1, ?, ?, ?, ?, ?, ?, ?, ?)";
		long id = jobIdNumber(jobId);
		inTransaction("addObjects", conn -> {
			long totalSize = 0;
			try (PreparedStatement pstmt = conn.prepareStatement(sql)) {
				for (ObjectRow r : rows) {
					bind(pstmt, r.path, r.isFile, r.mtime, r.size, r.versionId, r.etag, r.multipartInfo, r.isDelete, r.isLatest);
					pstmt.addBatch();
					totalSize += r.size;
				}
				pstmt.executeBatch();
			}
			update(conn, ADD_JOB_COUNTERS, rows.size(), totalSize, id);
			return null;
		});
	}

	@Override
	public void addTargetObjects(String jobId, List<ObjectRow> rows) {
		if (rows.isEmpty()) {
			return;
		}
		String sql = dialect.upsertTargetSql(table(jobId, TARGET_OBJECTS));
		inTransaction("addTargetObjects", conn -> {
			try (PreparedStatement pstmt = conn.prepareStatement(sql)) {
				for (ObjectRow r : rows) {
					// (path, version_id) 가 기본키라 NULL 대신 '' 를 넣는다.
					bind(pstmt, r.path, r.versionId == null ? "" : r.versionId, r.size, r.etag);
					pstmt.addBatch();
				}
				pstmt.executeBatch();
			}
			return null;
		});
	}

	@Override
	public void updateSkipRerun(String jobId) {
		update("updateSkipRerun", dialect.updateSkipRerunSql(table(jobId, RERUN_OBJECTS), table(jobId, OBJECTS)));
	}

	@Override
	public void infoSkipRerun(String jobId) {
		long id = jobIdNumber(jobId);
		String sql = "SELECT COUNT(*), COALESCE(SUM(size), 0) FROM " + table(jobId, RERUN_OBJECTS) + " WHERE skip_check = TRUE";
		inTransaction("infoSkipRerun", conn -> {
			long count;
			long size;
			try (PreparedStatement pstmt = conn.prepareStatement(sql);
				 ResultSet rs = pstmt.executeQuery()) {
				rs.next();
				count = rs.getLong(1);
				size = rs.getLong(2);
			}
			logger.info("rerun skip : count {}, size {}", count, size);
			if (count > 0) {
				update(conn, "UPDATE JOB SET skip_objects_count = skip_objects_count + ?, skip_objects_size = skip_objects_size + ? WHERE job_id = ?", count, size, id);
			}
			return null;
		});
	}

	@Override
	public void checkDeleteObjectsForReRun(String jobId) {
		String rerun = table(jobId, RERUN_OBJECTS);
		update("checkDeleteObjectsForReRun", "INSERT INTO " + rerun + " (path, size, object_state, mtime, etag, isdelete, islatest)"
				+ " SELECT A.path, A.size, 1, A.mtime, A.etag, TRUE, TRUE FROM " + table(jobId, OBJECTS) + " A"
				+ " LEFT OUTER JOIN " + rerun + " B ON A.path = B.path WHERE B.path IS NULL");
	}

	@Override
	public void deleteRerunTableForDeletedObjects(String jobId) {
		update("deleteRerunTableForDeletedObjects", "DELETE FROM " + table(jobId, RERUN_OBJECTS) + " WHERE isdelete = TRUE AND object_state = 3");
	}

	// ---------------------------------------------------------------------------------------------
	// 옮기기
	// ---------------------------------------------------------------------------------------------

	@Override
	public long getMaxSequence(String jobId, boolean rerun) {
		Long max = queryOne("getMaxSequence", "SELECT COALESCE(MAX(sequence), 0) FROM " + objectsTable(jobId, rerun), rs -> rs.getLong(1));
		return max == null ? 0 : max;
	}

	@Override
	public List<MoveData> getObjects(String jobId, boolean rerun, long from, long limit) {
		String sql = "SELECT " + OBJECT_COLUMNS + " FROM " + objectsTable(jobId, rerun) + " WHERE sequence > ? AND sequence <= ?";
		return withConnection("getObjects", conn -> {
			List<MoveData> list = new ArrayList<MoveData>();
			try (PreparedStatement pstmt = conn.prepareStatement(sql)) {
				bind(pstmt, from, from + limit);
				try (ResultSet rs = pstmt.executeQuery()) {
					while (rs.next()) {
						MoveData data = new MoveData();
						data.setPath(rs.getString("path"));
						data.setFile(rs.getBoolean("isfile"));
						data.setSize(rs.getLong("size"));
						data.setObjectState(rs.getInt("object_state"));
						data.setVersionId(rs.getString("version_id"));
						data.setETag(rs.getString("etag"));
						data.setMultiPartInfo(rs.getString("multipart_info"));
						data.setDelete(rs.getBoolean("isdelete"));
						data.setLatest(rs.getBoolean("islatest"));
						data.setSkipCheck(rs.getBoolean("skip_check"));
						list.add(data);
					}
				}
			}
			return list;
		});
	}

	@Override
	public void updateJobResult(String jobId, boolean success, String path, String versionId, long size, boolean rerun) {
		String counter = success
				? "UPDATE JOB SET moved_objects_count = moved_objects_count + 1, moved_objects_size = moved_objects_size + ? WHERE job_id = ?"
				: "UPDATE JOB SET failed_count = failed_count + 1, failed_size = failed_size + ? WHERE job_id = ?";
		String t = objectsTable(jobId, rerun);
		long id = jobIdNumber(jobId);
		inTransaction("updateJobResult", conn -> {
			updateObject(conn, t, "object_state = ?", path, versionId, success ? 3 : 4);
			update(conn, counter, size, id);
			return null;
		});
	}

	@Override
	public void updateSkipObject(String jobId, String path, String versionId, long size, boolean rerun) {
		String t = objectsTable(jobId, rerun);
		long id = jobIdNumber(jobId);
		inTransaction("updateSkipObject", conn -> {
			updateObject(conn, t, "object_state = 3, skip_check = TRUE", path, versionId);
			update(conn, "UPDATE JOB SET skip_objects_count = skip_objects_count + 1, skip_objects_size = skip_objects_size + ? WHERE job_id = ?", size, id);
			return null;
		});
	}

	@Override
	public void updateDeleted(String jobId, String path, String versionId, long size, boolean rerun) {
		String t = objectsTable(jobId, rerun);
		long id = jobIdNumber(jobId);
		inTransaction("updateDeleted", conn -> {
			updateObject(conn, t, "object_state = 3", path, versionId);
			update(conn, "UPDATE JOB SET delete_objects_count = delete_objects_count + 1, delete_objects_size = delete_objects_size + ? WHERE job_id = ?", size, id);
			return null;
		});
	}

	private boolean exists(String operation, String sql, Object... params) {
		return queryOne(operation, sql, rs -> Boolean.TRUE, params) != null;
	}

	@Override
	public boolean compareObject(String jobId, String path, String etag) {
		if (etag == null) {
			return false;
		}
		return exists("compareObject", "SELECT 1 FROM " + table(jobId, TARGET_OBJECTS) + " WHERE path = ? AND etag = ?", path, etag);
	}

	@Override
	public boolean compareObject(String jobId, String path, long size) {
		return exists("compareObject", "SELECT 1 FROM " + table(jobId, TARGET_OBJECTS) + " WHERE path = ? AND size = ?", path, size);
	}

	@Override
	public boolean isExistObject(String jobId, String path) {
		return exists("isExistObject", "SELECT 1 FROM " + table(jobId, TARGET_OBJECTS) + " WHERE path = ?", path);
	}

	// ---------------------------------------------------------------------------------------------
	// status
	// ---------------------------------------------------------------------------------------------

	private String statusSelect() {
		return "SELECT job_id, job_state, job_type, source_point, target_point, objects_count, objects_size, moved_objects_count, moved_objects_size,"
				+ " failed_count, failed_size, skip_objects_count, skip_objects_size, delete_objects_count, delete_objects_size,"
				+ " start, " + dialect.quote("end") + ", error_desc FROM JOB";
	}

	// 값의 Java 타입을 DB 와 상관없이 맞춘다(SQLite 는 작은 정수를 Integer 로 돌려준다). 행이 없으면 null.
	private List<HashMap<String, Object>> statusQuery(String where, Object... params) {
		String sql = statusSelect() + where;
		return withConnection("status", conn -> {
			List<HashMap<String, Object>> list = null;
			try (PreparedStatement pstmt = conn.prepareStatement(sql)) {
				bind(pstmt, params);
				try (ResultSet rs = pstmt.executeQuery()) {
					while (rs.next()) {
						if (list == null) {
							list = new ArrayList<HashMap<String, Object>>();
						}
						HashMap<String, Object> m = new HashMap<String, Object>();
						m.put(JOB_TABLE_COLUMN_JOB_ID, rs.getInt(1));
						m.put(JOB_TABLE_COLUMN_JOB_STATE, rs.getInt(2));
						String type = rs.getString(3);
						m.put(JOB_TABLE_COLUMN_JOB_TYPE, type == null ? null : type.trim());
						m.put(JOB_TABLE_COLUMN_SOURCE_POINT, rs.getString(4));
						m.put(JOB_TABLE_COLUMN_TARGET_POINT, rs.getString(5));
						m.put(JOB_TABLE_COLUMN_OBJECTS_COUNT, rs.getLong(6));
						m.put(JOB_TABLE_COLUMN_OBJECTS_SIZE, rs.getLong(7));
						m.put(JOB_TABLE_COLUMN_MOVED_OBJECTS_COUNT, rs.getLong(8));
						m.put(JOB_TABLE_COLUMN_MOVED_OBJECTS_SIZE, rs.getLong(9));
						m.put(JOB_TABLE_COLUMN_FAILED_COUNT, rs.getLong(10));
						m.put(JOB_TABLE_COLUMN_FAILED_SIZE, rs.getLong(11));
						m.put(JOB_TABLE_COLUMN_SKIP_OBJECTS_COUNT, rs.getLong(12));
						m.put(JOB_TABLE_COLUMN_SKIP_OBJECTS_SIZE, rs.getLong(13));
						m.put(JOB_TABLE_COLUMN_DELETE_OBJECT_COUNT, rs.getLong(14));
						m.put(JOB_TABLE_COLUMN_DELETE_OBJECT_SIZE, rs.getLong(15));
						m.put(JOB_TABLE_COLUMN_START, rs.getString(16));
						m.put(JOB_TABLE_COLUMN_END, rs.getString(17));
						m.put(JOB_TABLE_COLUMN_ERROR_DESC, rs.getString(18));
						list.add(m);
					}
				}
			}
			return list;
		});
	}

	@Override
	public List<HashMap<String, Object>> status() {
		return statusQuery(" ORDER BY job_id");
	}

	@Override
	public List<HashMap<String, Object>> status(String jobId) {
		return statusQuery(" WHERE job_id = ?", jobIdNumber(jobId));
	}

	@Override
	public List<HashMap<String, Object>> status(String srcBucket, String dstBucket) {
		return statusQuery(" WHERE source_point LIKE ? AND target_point LIKE ? ORDER BY job_id", "%" + srcBucket + "%", "%" + dstBucket + "%");
	}

	@Override
	public List<HashMap<String, Object>> statusSrcBucket(String bucket) {
		return statusQuery(" WHERE source_point LIKE ? ORDER BY job_id", "%" + bucket + "%");
	}

	@Override
	public List<HashMap<String, Object>> statusDstBucket(String bucket) {
		return statusQuery(" WHERE target_point LIKE ? ORDER BY job_id", "%" + bucket + "%");
	}
}
