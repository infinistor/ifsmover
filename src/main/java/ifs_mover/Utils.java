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

import java.util.regex.Matcher;
import java.util.regex.Pattern;
import com.google.common.base.CharMatcher;

import ifs_mover.db.Dialect;
import ifs_mover.db.JdbcMoverDB;
import ifs_mover.db.MoverDB;
import ifs_mover.db.RetryingMoverDB;

import org.slf4j.Logger;

public class Utils {
    private static MoverDB moverDB;
    // S3 이동을 다시 시도하는 횟수(ObjectMover). DB 작업의 다시 시도는 RetryingMoverDB 가 한다.
    public final static int RETRY_COUNT = 3;

    private static final CharMatcher VALID_BUCKET_CHAR =
			CharMatcher.inRange('a', 'z')
			.or(CharMatcher.inRange('0', '9'))
			.or(CharMatcher.is('-'))
			.or(CharMatcher.is('.'));
            
    public static boolean isValidBucketName(String bucketName) {
		if (bucketName == null ||
			bucketName.length() < 3 || bucketName.length() > 63 ||
			bucketName.startsWith(".") || bucketName.startsWith("-") ||
			bucketName.endsWith(".") || bucketName.endsWith("-") || bucketName.endsWith("-s3alias") ||
			!VALID_BUCKET_CHAR.matchesAllOf(bucketName) || 
			bucketName.startsWith("xn--") || bucketName.contains("..") ||
			bucketName.contains(".-") || bucketName.contains("-.")) {
			return false;
		}

		return true;
	}

    public static String getS3BucketName(String bucketName) {
		String bucket = bucketName.toLowerCase();
		if (bucket.length() < 3) {
			bucket = "ifs-" + bucket;
		} else if (bucket.length() > 63) {
			bucket = bucket.substring(0, 62);
		}

		if (bucket.startsWith(".") || bucket.startsWith("-")) {
			bucket = bucket.substring(1, bucket.length() - 1);
		}

		if (bucket.startsWith("xn--")) {
			bucket = bucket.substring(4, bucket.length() - 1);
		}

		if (bucket.endsWith(".") || bucket.endsWith("-")) {
			bucket = bucket.substring(0, bucket.length() - 2);
		}

		if (bucket.endsWith("-s3alias")) {
			bucket = bucket.substring(0, bucket.length() - 9);
		}

		bucket = bucket.replace("_", "-");
		bucket = bucket.replace("..", "");
		bucket = bucket.replace(".-", "");
		bucket = bucket.replace("-.", "");
		
		return bucket;
	}

	public static void logging(Logger log, Exception e) {
		log.error(e.getMessage());
		for (StackTraceElement k : e.getStackTrace() ) {
			log.error(k.toString());
		}
	}

	/**
	 * db_repository(mariadb·postgresql·sqlite)에 맞는 저장소. DB 오류면 RetryingMoverDB 가 다시 시도하고,
	 * 끝내 실패하면 JobFailure 에 적고 MoverDbException 을 던진다.
	 */
	public static synchronized MoverDB getDBInstance() {
		if (moverDB == null) {
			moverDB = RetryingMoverDB.wrap(new JdbcMoverDB(Dialect.of(MoverConfig.getInstance().getDBRepository())));
		}
		return moverDB;
	}

	// ifsmoverRest 는 job 마다 <job-path>/<uuid>/ 를 만들고 그 안의 source-<uuid> 를 -source= 로 넘긴다.
	private static final Pattern JOB_DIR_CONF = Pattern.compile(
			"(?:^|.*[/\\\\])([0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12})[/\\\\]source-[^/\\\\]+");
	private static volatile String jobLogDir = null;

	/** source 설정 파일이 job 디렉터리(<uuid>)에 있으면 그 디렉터리 이름, 아니면 null. */
	public static String jobDirName(String sourceConfPath) {
		if (sourceConfPath == null) {
			return null;
		}
		Matcher m = JOB_DIR_CONF.matcher(sourceConfPath);
		return m.matches() ? m.group(1) : null;
	}

	public static void setJobLogDir(String sourceConfPath) {
		jobLogDir = jobDirName(sourceConfPath);
	}

	public static String getJobLogDir() {
		return jobLogDir;
	}

	/** 로그 디렉터리(ifs-mover.xml 의 LOG_PATH) 기준의 job 로그 이름. job 디렉터리가 있으면 그 안에 남긴다. */
	public static String jobLogFileName(String jobId) {
		String name = "ifs_mover." + jobId + ".log";
		return jobLogDir == null ? name : jobLogDir + "/" + name;
	}
}
