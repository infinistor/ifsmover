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
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.zaxxer.hikari.HikariConfig;

/**
 * DB 마다 다른 부분만 모은다. 나머지 SQL 은 JdbcMoverDB 가 세 DB 에 같은 문장으로 쓴다.
 *
 * 공통 규칙
 * - 테이블 이름은 따옴표 없이 대문자로 쓴다(JOB, JOB_1_OBJECTS). MariaDB 는 그 이름 그대로(예전 테이블과 같다),
 *   PostgreSQL 은 소문자로 바꾸고, SQLite 는 대소문자를 가리지 않는다.
 * - 참·거짓은 TRUE/FALSE 로 쓴다(MariaDB 는 1/0, SQLite 3.23+ 도 받는다).
 * - end 는 예약어라 quote("end") 로 쓴다.
 */
public abstract class Dialect {
	protected static final Logger logger = LoggerFactory.getLogger(Dialect.class);

	public static final String MARIADB = "mariadb";
	public static final String POSTGRESQL = "postgresql";
	public static final String SQLITE = "sqlite";

	// 객체 목록 테이블에 거는 인덱스(이름 뒤에 붙는 말, 컬럼).
	protected static final String[][] OBJECT_INDEXES = {
		{ "path", "path, version_id" },
		{ "mtime", "mtime" },
		{ "state", "object_state" },
		{ "delete", "isdelete" },
	};

	public static Dialect of(String repository) {
		if (MARIADB.equalsIgnoreCase(repository)) {
			return new MariaDb();
		} else if (POSTGRESQL.equalsIgnoreCase(repository)) {
			return new Postgres();
		} else if (SQLITE.equalsIgnoreCase(repository)) {
			return new Sqlite();
		}
		throw new IllegalArgumentException("unknown db_repository : " + repository);
	}

	public abstract String name();

	/** 접속 풀 설정. DB 가 없으면 만든다(MariaDB·PostgreSQL). */
	public abstract HikariConfig poolConfig(String host, String port, String dbName, String user, String password, int poolSize) throws SQLException;

	/** 지금 시각을 'YYYY-MM-DD HH:MM:SS' 문자열로 주는 SQL 식. */
	public abstract String nowText();

	public abstract String quote(String identifier);

	/** JOB 테이블을 만들고, 예전 버전이 만든 JOB 에 없는 열(request_id)을 붙인다. */
	public abstract void createJobTable(Connection conn) throws SQLException;

	/** 객체 목록 테이블과 인덱스. 이미 있으면 그대로 둔다. */
	public abstract void createObjectTable(Connection conn, String table) throws SQLException;

	public abstract void createTargetTable(Connection conn, String table) throws SQLException;

	public abstract boolean tableExists(Connection conn, String table) throws SQLException;

	/** target 목록 넣기. 같은 (path, version_id) 가 있으면 size·etag 를 덮어쓴다. */
	public abstract String upsertTargetSql(String table);

	/** rerun 목록 중 지난번에 옮긴 객체(path·mtime 같고 object_state = 3)를 skip 으로. */
	public abstract String updateSkipRerunSql(String rerunTable, String objectsTable);

	/** ALTER TABLE ... RENAME 뒤에 할 일(인덱스 이름이 DB 전체에서 겹치면 안 되는 SQLite). */
	public void afterRename(Connection conn, String from, String to) throws SQLException {
	}

	protected static void execute(Connection conn, String sql) throws SQLException {
		try (Statement stmt = conn.createStatement()) {
			stmt.execute(sql);
		}
	}

	protected static long count(Connection conn, String sql, String param) throws SQLException {
		try (PreparedStatement pstmt = conn.prepareStatement(sql)) {
			pstmt.setString(1, param);
			try (ResultSet rs = pstmt.executeQuery()) {
				return rs.next() ? rs.getLong(1) : 0;
			}
		}
	}

	protected static int poolSizeOrDefault(int poolSize) {
		return poolSize > 0 ? poolSize : 5;
	}

	// ---------------------------------------------------------------------------------------------

	static final class MariaDb extends Dialect {
		// 접속 단계에 상한을 둔다(응답 없는 연결을 끝없이 기다리면 Hikari 의 연결 추가 스레드가 멈춘다).
		// 질의 응답 대기(socketTimeout)는 두지 않는다. rerun 의 INSERT ... SELECT 처럼 오래 걸리는 문장이 있다.
		private static final int CONNECT_TIMEOUT_MS = 10000;

		@Override
		public String name() {
			return MARIADB;
		}

		@Override
		public HikariConfig poolConfig(String host, String port, String dbName, String user, String password, int poolSize) {
			HikariConfig config = new HikariConfig();
			config.setJdbcUrl("jdbc:mariadb://" + host + ":" + port + "/" + dbName
					+ "?createDatabaseIfNotExist=true&useUnicode=true&characterEncoding=utf8"
					+ "&connectTimeout=" + CONNECT_TIMEOUT_MS + "&tcpKeepAlive=true");
			config.setDriverClassName("org.mariadb.jdbc.Driver");
			config.setUsername(user);
			config.setPassword(password);
			config.setMaximumPoolSize(poolSizeOrDefault(poolSize));
			config.setMinimumIdle(1);
			return config;
		}

		@Override
		public String nowText() {
			return "NOW()";
		}

		@Override
		public String quote(String identifier) {
			return "`" + identifier + "`";
		}

		@Override
		public void createJobTable(Connection conn) throws SQLException {
			execute(conn, "CREATE TABLE IF NOT EXISTS `JOB` ("
					+ "`job_id` INT NOT NULL AUTO_INCREMENT,"
					+ "`job_state` INT NOT NULL DEFAULT '0',"
					+ "`pid` INT NOT NULL,"
					+ "`request_id` VARCHAR(64) DEFAULT NULL,"
					+ "`job_type` CHAR(5) NOT NULL,"
					+ "`source_point` VARCHAR(1024) NOT NULL,"
					+ "`target_point` VARCHAR(1024) NOT NULL,"
					+ "`objects_count` BIGINT DEFAULT '0',"
					+ "`objects_size` BIGINT DEFAULT '0',"
					+ "`moved_objects_count` BIGINT DEFAULT '0',"
					+ "`moved_objects_size` BIGINT DEFAULT '0',"
					+ "`failed_count` BIGINT DEFAULT '0',"
					+ "`failed_size` BIGINT DEFAULT '0',"
					+ "`skip_objects_count` BIGINT DEFAULT '0',"
					+ "`skip_objects_size` BIGINT DEFAULT '0',"
					+ "`delete_objects_count` BIGINT DEFAULT '0',"
					+ "`delete_objects_size` BIGINT DEFAULT '0',"
					+ "`start` VARCHAR(128),"
					+ "`end` VARCHAR(128),"
					+ "`error_desc` TEXT,"
					+ "PRIMARY KEY(`job_id`),"
					+ "KEY `idx_job_request_id` (`request_id`)) ENGINE=InnoDB DEFAULT CHARSET=utf8");

			String hasColumn = "SELECT COUNT(*) FROM information_schema.COLUMNS"
					+ " WHERE TABLE_SCHEMA = DATABASE() AND LOWER(TABLE_NAME) = 'job' AND COLUMN_NAME = ?";
			if (count(conn, hasColumn, "request_id") == 0) {
				logger.info("JOB table has no request_id column, adding it");
				try {
					execute(conn, "ALTER TABLE JOB ADD COLUMN request_id VARCHAR(64) DEFAULT NULL AFTER pid, ADD INDEX idx_job_request_id (request_id)");
				} catch (SQLException e) {
					// 같은 때 시작한 다른 ifs_mover 가 먼저 붙였으면 실패해도 된다.
					if (count(conn, hasColumn, "request_id") == 0) {
						throw e;
					}
				}
			}
		}

		// mtime 만 예전(VARCHAR(26))보다 길다. 파일의 수정 시각은 나노초까지 적으면 30자라, 26자로는 file 이관이 실패했다.
		// 나머지는 예전 버전과 같은 정의다(path 는 바이트 비교인 VARBINARY). 인덱스 이름은 테이블마다 따로라 겹치지 않는다.
		@Override
		public void createObjectTable(Connection conn, String table) throws SQLException {
			execute(conn, "CREATE TABLE IF NOT EXISTS " + table + " ("
					+ "`sequence` BIGINT AUTO_INCREMENT,"
					+ "`path` VARBINARY(2048) NOT NULL,"
					+ "`size` BIGINT NOT NULL,"
					+ "`object_state` INT NOT NULL DEFAULT 0,"
					+ "`isfile` BOOLEAN DEFAULT true,"
					+ "`skip_check` BOOLEAN DEFAULT false,"
					+ "`mtime` VARCHAR(64) NOT NULL,"
					+ "`version_id` VARCHAR(64),"
					+ "`etag` VARCHAR(64),"
					+ "`multipart_info` TEXT DEFAULT NULL,"
					+ "`isdelete` BOOLEAN DEFAULT false,"
					+ "`islatest` BOOLEAN DEFAULT false,"
					+ "`error_date` TEXT,"
					+ "`error_code` TEXT,"
					+ "`error_desc` TEXT,"
					+ "PRIMARY KEY(`sequence`), INDEX idx_path(`path`), INDEX idx_mtime(`mtime`), INDEX idx_state(`object_state`), INDEX idx_delete(`isdelete`))"
					+ " ENGINE=InnoDB DEFAULT CHARSET=utf8");
		}

		@Override
		public void createTargetTable(Connection conn, String table) throws SQLException {
			execute(conn, "CREATE TABLE IF NOT EXISTS " + table + " ("
					+ "`path` VARBINARY(2048) NOT NULL,"
					+ "`version_id` VARCHAR(64) NOT NULL DEFAULT '',"
					+ "`size` BIGINT NOT NULL,"
					+ "`etag` VARCHAR(64),"
					+ "PRIMARY KEY(`path`, `version_id`)) ENGINE=InnoDB DEFAULT CHARSET=utf8");
		}

		@Override
		public boolean tableExists(Connection conn, String table) throws SQLException {
			return count(conn, "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?", table) > 0;
		}

		@Override
		public String upsertTargetSql(String table) {
			return "INSERT INTO " + table + " (path, version_id, size, etag) VALUES (?, ?, ?, ?)"
					+ " ON DUPLICATE KEY UPDATE size = VALUES(size), etag = VALUES(etag)";
		}

		@Override
		public String updateSkipRerunSql(String rerunTable, String objectsTable) {
			return "UPDATE " + rerunTable + " A JOIN " + objectsTable + " B ON A.path = B.path AND A.mtime = B.mtime"
					+ " SET A.skip_check = TRUE, A.object_state = 3 WHERE B.object_state = 3";
		}
	}

	// ---------------------------------------------------------------------------------------------

	static final class Postgres extends Dialect {
		// 접속·로그인 단계에 상한을 둔다. 질의 응답 대기(socketTimeout)는 두지 않는다(MariaDB 와 같은 이유).
		private static final int CONNECT_TIMEOUT_SEC = 10;
		private static final int LOGIN_TIMEOUT_SEC = 10;
		private static final String MAINTENANCE_DB = "postgres";

		@Override
		public String name() {
			return POSTGRESQL;
		}

		private static String url(String host, String port, String dbName) {
			return "jdbc:postgresql://" + host + ":" + port + "/" + dbName
					+ "?connectTimeout=" + CONNECT_TIMEOUT_SEC + "&loginTimeout=" + LOGIN_TIMEOUT_SEC
					+ "&tcpKeepAlive=true&ApplicationName=ifs_mover";
		}

		@Override
		public HikariConfig poolConfig(String host, String port, String dbName, String user, String password, int poolSize) throws SQLException {
			createDatabaseIfMissing(host, port, dbName, user, password);
			HikariConfig config = new HikariConfig();
			config.setJdbcUrl(url(host, port, dbName));
			config.setDriverClassName("org.postgresql.Driver");
			config.setUsername(user);
			config.setPassword(password);
			config.setMaximumPoolSize(poolSizeOrDefault(poolSize));
			config.setMinimumIdle(1);
			return config;
		}

		// MariaDB 의 createDatabaseIfNotExist 와 같은 동작. 관리용 DB(postgres)에 붙어 pg_database 로 확인하고 없으면 만든다.
		// 대상 DB 에 접속해 보고 "DB 없음"(3D000)을 기다리는 방식은 pgbouncer 를 거치면 맞지 않는다. pgbouncer 는 실패를
		// 잠깐 기억했다가(server_login_retry) 자기 오류로 돌려주기 때문이다.
		// 관리용 DB 에 붙지 못하면(권한 등) 확인을 건너뛴다. DB 가 없으면 이어지는 접속에서 실패한다.
		private static void createDatabaseIfMissing(String host, String port, String dbName, String user, String password) throws SQLException {
			try {
				// 한 jar 로 묶을 때 드라이버 등록 파일(META-INF/services)이 다른 드라이버 것과 겹칠 수 있어 직접 올린다.
				Class.forName("org.postgresql.Driver");
			} catch (ClassNotFoundException e) {
				throw new SQLException("postgresql driver not found", e);
			}
			if (dbName.indexOf('"') >= 0) {
				throw new SQLException("invalid database name : " + dbName);
			}
			Properties props = new Properties();
			props.setProperty("user", user);
			props.setProperty("password", password);
			try (Connection conn = DriverManager.getConnection(url(host, port, MAINTENANCE_DB), props)) {
				if (count(conn, "SELECT COUNT(*) FROM pg_database WHERE datname = ?", dbName) > 0) {
					return;
				}
				logger.info("database {} does not exist, creating it", dbName);
				execute(conn, "CREATE DATABASE \"" + dbName + "\"");
			} catch (SQLException e) {
				logger.warn("cannot check database {} through {} : {}", dbName, MAINTENANCE_DB, e.getMessage());
			}
		}

		@Override
		public String nowText() {
			return "to_char(now(), 'YYYY-MM-DD HH24:MI:SS')";
		}

		@Override
		public String quote(String identifier) {
			return "\"" + identifier + "\"";
		}

		@Override
		public void createJobTable(Connection conn) throws SQLException {
			execute(conn, "CREATE TABLE IF NOT EXISTS JOB ("
					+ "job_id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,"
					+ "job_state INTEGER NOT NULL DEFAULT 0,"
					+ "pid INTEGER NOT NULL,"
					+ "request_id VARCHAR(64),"
					+ "job_type VARCHAR(5) NOT NULL,"
					+ "source_point TEXT NOT NULL,"
					+ "target_point TEXT NOT NULL,"
					+ "objects_count BIGINT DEFAULT 0,"
					+ "objects_size BIGINT DEFAULT 0,"
					+ "moved_objects_count BIGINT DEFAULT 0,"
					+ "moved_objects_size BIGINT DEFAULT 0,"
					+ "failed_count BIGINT DEFAULT 0,"
					+ "failed_size BIGINT DEFAULT 0,"
					+ "skip_objects_count BIGINT DEFAULT 0,"
					+ "skip_objects_size BIGINT DEFAULT 0,"
					+ "delete_objects_count BIGINT DEFAULT 0,"
					+ "delete_objects_size BIGINT DEFAULT 0,"
					+ "start VARCHAR(128),"
					+ "\"end\" VARCHAR(128),"
					+ "error_desc TEXT)");
			execute(conn, "ALTER TABLE JOB ADD COLUMN IF NOT EXISTS request_id VARCHAR(64)");
			execute(conn, "CREATE INDEX IF NOT EXISTS job_request_id_idx ON JOB (request_id)");
		}

		// 인덱스·기본키에 이름을 주지 않는다. rerun 은 rerun 테이블을 objects 로 이름만 바꾼 뒤 rerun 테이블을 새로 만드는데,
		// PostgreSQL 의 인덱스 이름은 스키마 안에서 겹치면 안 된다. 이름을 비워 두면 PostgreSQL 이 겹치지 않는 이름을 고른다.
		// 그래서 테이블이 없을 때만 테이블과 인덱스를 한 트랜잭션으로 만든다.
		@Override
		public void createObjectTable(Connection conn, String table) throws SQLException {
			boolean autoCommit = conn.getAutoCommit();
			conn.setAutoCommit(false);
			try {
				if (!tableExists(conn, table)) {
					execute(conn, "CREATE TABLE " + table + " ("
							+ "sequence BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,"
							+ "path TEXT COLLATE \"C\" NOT NULL,"
							+ "size BIGINT NOT NULL,"
							+ "object_state INTEGER NOT NULL DEFAULT 0,"
							+ "isfile BOOLEAN DEFAULT TRUE,"
							+ "skip_check BOOLEAN DEFAULT FALSE,"
							+ "mtime TEXT NOT NULL,"
							+ "version_id TEXT,"
							+ "etag TEXT,"
							+ "multipart_info TEXT,"
							+ "isdelete BOOLEAN DEFAULT FALSE,"
							+ "islatest BOOLEAN DEFAULT FALSE,"
							+ "error_date TEXT,"
							+ "error_code TEXT,"
							+ "error_desc TEXT)");
					for (String[] index : OBJECT_INDEXES) {
						execute(conn, "CREATE INDEX ON " + table + " (" + index[1] + ")");
					}
				}
				conn.commit();
			} catch (SQLException e) {
				conn.rollback();
				throw e;
			} finally {
				conn.setAutoCommit(autoCommit);
			}
		}

		// MariaDB 와 같이 (path, version_id) 가 기본키라 version_id 가 없으면 '' 로 넣는다.
		@Override
		public void createTargetTable(Connection conn, String table) throws SQLException {
			execute(conn, "CREATE TABLE IF NOT EXISTS " + table + " ("
					+ "path TEXT COLLATE \"C\" NOT NULL,"
					+ "version_id TEXT NOT NULL DEFAULT '',"
					+ "size BIGINT NOT NULL,"
					+ "etag TEXT,"
					+ "PRIMARY KEY (path, version_id))");
		}

		@Override
		public boolean tableExists(Connection conn, String table) throws SQLException {
			try (PreparedStatement pstmt = conn.prepareStatement("SELECT to_regclass(?) IS NOT NULL")) {
				pstmt.setString(1, table);
				try (ResultSet rs = pstmt.executeQuery()) {
					return rs.next() && rs.getBoolean(1);
				}
			}
		}

		@Override
		public String upsertTargetSql(String table) {
			return "INSERT INTO " + table + " (path, version_id, size, etag) VALUES (?, ?, ?, ?)"
					+ " ON CONFLICT (path, version_id) DO UPDATE SET size = EXCLUDED.size, etag = EXCLUDED.etag";
		}

		@Override
		public String updateSkipRerunSql(String rerunTable, String objectsTable) {
			return "UPDATE " + rerunTable + " AS A SET skip_check = TRUE, object_state = 3 FROM " + objectsTable + " AS B"
					+ " WHERE B.object_state = 3 AND A.path = B.path AND A.mtime = B.mtime";
		}
	}

	// ---------------------------------------------------------------------------------------------

	static final class Sqlite extends Dialect {
		// ifs_mover 를 실행한 디렉터리(ifsmoverRest 의 ifsmover-path)의 파일. ifsmoverRest 도 같은 파일을 연다.
		static final String DB_FILE = "ifs-mover.db";
		private static final int BUSY_TIMEOUT_MS = 60000;

		@Override
		public String name() {
			return SQLITE;
		}

		// 여러 스레드가 연결을 따로 쓴다. 쓰기는 SQLite 가 한 번에 하나씩 하고, 기다리는 쪽은 busy_timeout 만큼 기다린다.
		// 트랜잭션은 IMMEDIATE 로 연다. 읽다가 쓰기로 바꾸는 트랜잭션은 기다리지 않고 SQLITE_BUSY 로 실패하기 때문이다.
		@Override
		public HikariConfig poolConfig(String host, String port, String dbName, String user, String password, int poolSize) {
			HikariConfig config = new HikariConfig();
			config.setJdbcUrl("jdbc:sqlite:" + DB_FILE);
			config.setDriverClassName("org.sqlite.JDBC");
			config.addDataSourceProperty("journal_mode", "WAL");
			config.addDataSourceProperty("synchronous", "NORMAL");
			config.addDataSourceProperty("busy_timeout", String.valueOf(BUSY_TIMEOUT_MS));
			config.addDataSourceProperty("transaction_mode", "IMMEDIATE");
			config.setMaximumPoolSize(poolSizeOrDefault(poolSize));
			config.setMinimumIdle(1);
			return config;
		}

		@Override
		public String nowText() {
			return "datetime('now', 'localtime')";
		}

		@Override
		public String quote(String identifier) {
			return "\"" + identifier + "\"";
		}

		@Override
		public void createJobTable(Connection conn) throws SQLException {
			execute(conn, "CREATE TABLE IF NOT EXISTS JOB ("
					+ "job_id INTEGER PRIMARY KEY AUTOINCREMENT,"
					+ "job_state INTEGER NOT NULL DEFAULT 0,"
					+ "pid INTEGER NOT NULL,"
					+ "request_id TEXT,"
					+ "job_type TEXT NOT NULL,"
					+ "source_point TEXT NOT NULL,"
					+ "target_point TEXT NOT NULL,"
					+ "objects_count INTEGER DEFAULT 0,"
					+ "objects_size INTEGER DEFAULT 0,"
					+ "moved_objects_count INTEGER DEFAULT 0,"
					+ "moved_objects_size INTEGER DEFAULT 0,"
					+ "failed_count INTEGER DEFAULT 0,"
					+ "failed_size INTEGER DEFAULT 0,"
					+ "skip_objects_count INTEGER DEFAULT 0,"
					+ "skip_objects_size INTEGER DEFAULT 0,"
					+ "delete_objects_count INTEGER DEFAULT 0,"
					+ "delete_objects_size INTEGER DEFAULT 0,"
					+ "start TEXT,"
					+ "\"end\" TEXT,"
					+ "error_desc TEXT)");

			boolean hasRequestId = false;
			try (Statement stmt = conn.createStatement();
				 ResultSet rs = stmt.executeQuery("PRAGMA table_info('JOB')")) {
				while (rs.next()) {
					if ("request_id".equalsIgnoreCase(rs.getString("name"))) {
						hasRequestId = true;
					}
				}
			}
			if (!hasRequestId) {
				logger.info("JOB table has no request_id column, adding it");
				execute(conn, "ALTER TABLE JOB ADD COLUMN request_id TEXT");
			}
			execute(conn, "CREATE INDEX IF NOT EXISTS JOB_request_id_idx ON JOB (request_id)");
		}

		private static void createIndexes(Connection conn, String table) throws SQLException {
			for (String[] index : OBJECT_INDEXES) {
				execute(conn, "CREATE INDEX IF NOT EXISTS " + table + "_" + index[0] + "_idx ON " + table + " (" + index[1] + ")");
			}
		}

		@Override
		public void createObjectTable(Connection conn, String table) throws SQLException {
			execute(conn, "CREATE TABLE IF NOT EXISTS " + table + " ("
					+ "sequence INTEGER PRIMARY KEY AUTOINCREMENT,"
					+ "path TEXT NOT NULL,"
					+ "size INTEGER NOT NULL,"
					+ "object_state INTEGER NOT NULL DEFAULT 0,"
					+ "isfile INTEGER DEFAULT 1,"
					+ "skip_check INTEGER DEFAULT 0,"
					+ "mtime TEXT NOT NULL,"
					+ "version_id TEXT,"
					+ "etag TEXT,"
					+ "multipart_info TEXT,"
					+ "isdelete INTEGER DEFAULT 0,"
					+ "islatest INTEGER DEFAULT 0,"
					+ "error_date TEXT,"
					+ "error_code TEXT,"
					+ "error_desc TEXT)");
			createIndexes(conn, table);
		}

		@Override
		public void createTargetTable(Connection conn, String table) throws SQLException {
			execute(conn, "CREATE TABLE IF NOT EXISTS " + table + " ("
					+ "path TEXT NOT NULL,"
					+ "version_id TEXT NOT NULL DEFAULT '',"
					+ "size INTEGER NOT NULL,"
					+ "etag TEXT,"
					+ "PRIMARY KEY (path, version_id))");
		}

		@Override
		public boolean tableExists(Connection conn, String table) throws SQLException {
			return count(conn, "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ? COLLATE NOCASE", table) > 0;
		}

		@Override
		public String upsertTargetSql(String table) {
			return "INSERT INTO " + table + " (path, version_id, size, etag) VALUES (?, ?, ?, ?)"
					+ " ON CONFLICT (path, version_id) DO UPDATE SET size = excluded.size, etag = excluded.etag";
		}

		@Override
		public String updateSkipRerunSql(String rerunTable, String objectsTable) {
			return "UPDATE " + rerunTable + " AS A SET skip_check = TRUE, object_state = 3 FROM " + objectsTable + " AS B"
					+ " WHERE B.object_state = 3 AND A.path = B.path AND A.mtime = B.mtime";
		}

		// SQLite 의 인덱스 이름은 DB 전체에서 겹치면 안 되고, 테이블 이름을 바꿔도 인덱스 이름은 그대로다.
		// 그대로 두면 같은 이름으로 새로 만드는 rerun 테이블에 인덱스가 생기지 않는다. 새 이름으로 다시 만든다.
		@Override
		public void afterRename(Connection conn, String from, String to) throws SQLException {
			for (String[] index : OBJECT_INDEXES) {
				execute(conn, "DROP INDEX IF EXISTS " + from + "_" + index[0] + "_idx");
			}
			createIndexes(conn, to);
		}
	}
}
