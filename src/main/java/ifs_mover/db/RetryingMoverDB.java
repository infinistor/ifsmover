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

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import ifs_mover.JobFailure;

/**
 * MoverDB 를 감싸서 일시적인 DB 오류(접속 끊김·잠금·교착, MoverDbException.isRetryable)면 간격을 늘려 가며 다시 시도한다.
 * 끝내 실패하면 JobFailure 에 적고 예외를 그대로 던진다.
 *
 * 다시 시도해도 되는 까닭: 여러 문장을 바꾸는 메서드는 한 트랜잭션이라 실패하면 아무것도 반영되지 않는다.
 * (예전 Utils 는 5ms 간격으로 3번 다시 시도해서 DB 가 잠깐만 끊겨도 포기했고, 크기 합이 0 이면 실패로 보고 같은 목록을 또 넣었다.)
 */
public final class RetryingMoverDB implements InvocationHandler {
	private static final Logger logger = LoggerFactory.getLogger(RetryingMoverDB.class);

	// 1+2+4+8+16+30 초. DB 이중화 절체(수십 초)를 넘길 수 있게 한다.
	private static final long[] BACKOFF_MS = { 1000, 2000, 4000, 8000, 16000, 30000 };

	// 다시 시도하면 안 되는 것: 접속 풀 생성, job 행 만들기(응답만 끊겼으면 job 이 두 개 생긴다).
	private static final Set<String> NO_RETRY = new HashSet<String>(Arrays.asList("init", "createJob"));

	private final MoverDB target;

	private RetryingMoverDB(MoverDB target) {
		this.target = target;
	}

	public static MoverDB wrap(MoverDB target) {
		return (MoverDB) Proxy.newProxyInstance(MoverDB.class.getClassLoader(), new Class<?>[] { MoverDB.class }, new RetryingMoverDB(target));
	}

	@Override
	public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
		if (method.getDeclaringClass() == Object.class || NO_RETRY.contains(method.getName())) {
			return call(method, args);
		}

		for (int attempt = 0; ; attempt++) {
			try {
				return call(method, args);
			} catch (MoverDbException e) {
				if (!e.isRetryable() || attempt >= BACKOFF_MS.length) {
					logger.error("{} failed after {} retries : {}", method.getName(), attempt, e.getMessage());
					JobFailure.fail(e.getMessage());
					throw e;
				}
				logger.warn("{} failed, retry in {} ms ({}/{}) : {}", method.getName(), BACKOFF_MS[attempt], attempt + 1, BACKOFF_MS.length, e.getMessage());
				Thread.sleep(BACKOFF_MS[attempt]);
			}
		}
	}

	private Object call(Method method, Object[] args) throws Throwable {
		try {
			return method.invoke(target, args);
		} catch (InvocationTargetException e) {
			throw e.getCause();
		}
	}
}
