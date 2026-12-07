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
package ifs_mover;

import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 이 프로세스가 돌리는 job 이 계속할 수 없게 됐는지. 처음 실패한 까닭만 남긴다.
 *
 * DB 작업이 다시 시도해도 실패하거나 작업 스레드가 예상 못 한 예외로 끝나면 여기에 적는다.
 * 목록 만들기·옮기기 스레드는 이 값을 보고 멈추고, Main 은 job 을 COMPLETE 가 아니라 ERROR 로 끝낸다.
 * (예전에는 이런 실패를 로그로만 남기고 job 을 COMPLETE 로 끝내서, 빠진 객체가 있어도 알 수 없었다.)
 */
public final class JobFailure {
	private static final Logger logger = LoggerFactory.getLogger(JobFailure.class);
	private static final AtomicReference<String> reason = new AtomicReference<String>();

	private JobFailure() {
	}

	public static void fail(String why) {
		if (reason.compareAndSet(null, why)) {
			logger.error("job failed : {}", why);
		}
	}

	public static boolean isFailed() {
		return reason.get() != null;
	}

	public static String reason() {
		return reason.get();
	}
}
