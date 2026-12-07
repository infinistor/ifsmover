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

import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;

/**
 * DB 작업이 실패했다. MoverDB 의 모든 메서드는 실패를 숨기지 않고 이 예외로 알린다.
 * (예전 구현은 로그만 남기고 false·빈 목록·0 을 돌려줘서, 호출한 쪽이 "없음"과 "실패"를 구분하지 못했다.)
 *
 * retryable 은 다시 시도하면 될 수도 있는 실패(접속 끊김, 잠금 대기·교착, DB 재시작 중)다.
 * SQL 오류·제약 위반처럼 다시 해도 같은 실패는 바로 job 을 멈춘다.
 */
public class MoverDbException extends RuntimeException {
	private static final long serialVersionUID = 1L;

	private final boolean retryable;

	public MoverDbException(String operation, Throwable cause) {
		super(operation + " failed : " + cause.getMessage(), cause);
		this.retryable = isTransient(cause);
	}

	public boolean isRetryable() {
		return retryable;
	}

	private static boolean isTransient(Throwable cause) {
		if (cause instanceof SQLTransientException || cause instanceof SQLRecoverableException) {
			return true;
		}
		if (!(cause instanceof SQLException)) {
			return false;
		}
		SQLException e = (SQLException) cause;
		String state = e.getSQLState();
		if (state != null && (state.startsWith("08")      // 접속 끊김·실패
				|| state.startsWith("40")                  // 교착·직렬화 실패
				|| state.startsWith("57P")                 // PostgreSQL 종료·재시작 중
				|| state.startsWith("53"))) {              // 자원 부족(연결 수 등)
			return true;
		}
		int code = e.getErrorCode();
		if (code == 1205 || code == 1213) {                // MariaDB 잠금 대기 시간 초과·교착
			return true;
		}
		if (cause.getClass().getName().startsWith("org.sqlite.") && (code == 5 || code == 6)) { // SQLITE_BUSY·LOCKED
			return true;
		}
		// 드라이버가 SQLState 없이 I/O 오류로 알리는 경우(소켓 끊김)
		for (Throwable t = e.getCause(); t != null; t = t.getCause()) {
			if (t instanceof java.io.IOException) {
				return true;
			}
		}
		return false;
	}
}
