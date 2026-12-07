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

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * jar 의 버전. 빌드할 때 Maven 이 version.properties 에 pom 의 version, git 커밋, 빌드 시각을 넣는다.
 * 운영 서버에서 어떤 빌드가 돌고 있는지 알 수 있게 --version 과 시작 로그에 쓴다.
 */
public final class Version {
	private static final String RESOURCE = "/ifs_mover/version.properties";
	private static final Properties props = load();

	private Version() {
	}

	private static Properties load() {
		Properties p = new Properties();
		try (InputStream in = Version.class.getResourceAsStream(RESOURCE)) {
			if (in != null) {
				p.load(in);
			}
		} catch (IOException e) {
			// 버전 정보가 없어도 프로그램은 돈다.
		}
		return p;
	}

	// 빌드에서 채워지지 않은 값(${...})은 unknown 으로 본다.
	private static String get(String key) {
		String v = props.getProperty(key);
		return (v == null || v.isEmpty() || v.startsWith("${")) ? "unknown" : v;
	}

	public static String version() {
		return get("version");
	}

	public static String commit() {
		String commit = get("commit");
		return "true".equals(props.getProperty("dirty")) ? commit + "-dirty" : commit;
	}

	public static String buildTime() {
		return get("build.time");
	}

	/** 예: ifs-mover 0.4.0 (commit d17fb56, built 2026-12-07T19:30:00+09:00) */
	public static String line() {
		return get("name") + " " + version() + " (commit " + commit() + ", built " + buildTime() + ")";
	}
}
