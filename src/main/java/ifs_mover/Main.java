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

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.RuntimeMXBean;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.HashMap;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import com.amazonaws.services.s3.internal.SkipMd5CheckStrategy;
import com.google.common.base.Strings;

import ifs_mover.db.MoverDB;
import ifs_mover.repository.Repository;

public class Main {

	private static final Logger logger = LoggerFactory.getLogger(Main.class);
	private static final String JOBID_PATH = "./.jobId";
	private static final String REST_SOURCE_CONF_PREFIX = "source-";
	private static final String SOURCE_OPTION = "-source=";
	private static final int REQUEST_ID_MAX_LENGTH = 64;
	private static final String IFS_MOVER_JAR = "ifs-mover.jar";
	private static final int THREAD_COUNT = 5;
	
	private static final long UNIT_G = (1000 * 1000 * 1000);
	private static final long UNIT_M = (1000 * 1000);
	private static final long UNIT_K = 1000;
	
	private static final int STATE_INIT = 0;
	private static final int STATE_MOVE = 1;
	private static final int STATE_COMPLETE = 4;
	private static final int STATE_STOP = 5;
	private static final int STATE_REMOVE = 6;
	private static final int STATE_RERUN = 7;
	private static final int STATE_RERUN_MOVE = 8;
	private static final int STATE_ERROR = 10;
	
	private static final String IFS_MOVER_END = "IFS_MOVER({}) END";

	private static final String JOB_IS = "Job : ";
	private static final String PREPARE = "Preparing";
	private static final String PROGRESS = "Progress";
	private static final String TOTAL = "Total";
	private static final String MOVED = "Moved";
	private static final String FAILED = "Failed";
	private static final String SKIPPED = "Skipped";
	private static final String DELETED = "Deleted";
	private static final String FORMAT_START = "%-5s\t%-15s%22s";
	private static final String FORMAT_START_END = "%-5s\t%-15s%22s - %s";
	private static final String FORMAT_G = "%-10s : %,14d/ %,10.2fG";
	private static final String FORMAT_M = "%-10s : %,14d/ %,10.2fM";
	private static final String FORMAT_K = "%-10s : %,14d/ %,10.2fK";
	private static final String FORMAT_B = "%-10s : %,14d/ %,10dB";

	public static void main(String[] args) {
		// java -jar ifs-mover.jar --version (예전 -v 도 받는다)
		if (args.length == 1 && (args[0].equals("--version") || args[0].equals("-v"))) {
			System.out.println(Version.line());
			System.exit(0);
		}
		
		IMOptions options = new IMOptions(args);
		options.handleOptions();
		
		IMOptions.WORK_TYPE type = options.getWorkType();
		
		ManagementFactory.getRuntimeMXBean();
		RuntimeMXBean rt = ManagementFactory.getRuntimeMXBean();
		String processID = rt.getName();
		  
		String pid = processID.substring(0, processID.indexOf("@"));
		
		String jobId = null;
		int threadCount = options.getThreadCount();
		if (threadCount <= 0) {
			threadCount = THREAD_COUNT;
		}
		String inventoryFileName = options.getInventoryFileName();
		
		MoverConfig config = MoverConfig.getInstance();
		config.configure();
		logger.info("{}", Version.line());
		logger.info("db init ... pool size : {}", config.getDbPoolSize());
		try {
			Utils.getDBInstance().init(config.getDbHost(), config.getDbPort(), config.getDatabase(), config.getDbUser(), config.getDbPass(), config.getDbPoolSize());
		} catch (Exception e) {
			logger.error(e.getMessage());
			System.exit(-1);
		}
		
		switch (type) {
		case CHECK:
			logger.info("IFS_MOVER({}) CHECK START", pid);
			ObjectMover checkObjectMover = new ObjectMover.Builder(jobId)
				.sourceConfig(options.getSourceConfig())
				.targetConfig(options.getTargetConfig())
				.moverConfig(config)
				.threadCount(threadCount)
				.type(options.getType())
				.isRerun(false)
				// .inventoryFileName(inventoryFileName)
				.build();
			
			checkObjectMover.check();
			System.out.println("Check success.");
			logger.info(IFS_MOVER_END, pid);
			break;
			
		case MOVE:
			String requestId = requestIdFromSourceConf(options.getSourceConfPath());
			try {
				jobId = String.valueOf(Utils.getDBInstance().createJob(requestId, pid, options.getType(), options.getSourceConfig(), options.getTargetConfig()));
			} catch (Exception e) {
				logger.error("failed to create job : {}", e.getMessage());
				System.out.println("Failed to create job : " + e.getMessage());
				logger.info(IFS_MOVER_END, pid);
				System.exit(-1);
			}
			logger.info("jobId = {}, requestId = {}", jobId, requestId);

			Utils.setJobLogDir(options.getSourceConfPath());
			if (Utils.getJobLogDir() == null) {
				writeJobID(jobId, requestId);
			}
			MDC.put("logFileName", Utils.jobLogFileName(jobId));
			logger.info("IFS_MOVER({}) MOVE START", pid);
			try {
				logger.info("create jobid table ...");
				Utils.getDBInstance().createMoveObjectTable(jobId);
				Utils.getDBInstance().createTargetObjectTable(jobId);

				ObjectMover objectMover = new ObjectMover.Builder(jobId)
						.sourceConfig(options.getSourceConfig())
						.targetConfig(options.getTargetConfig())
						.moverConfig(config)
						.threadCount(threadCount)
						.type(options.getType())
						.isRerun(false)
						// .inventoryFileName(inventoryFileName)
						.build();
				objectMover.init();
				Utils.getDBInstance().updateJobState(jobId, type);
				objectMover.moveObjects();
			} catch (RuntimeException e) {
				Utils.logging(logger, e);
				JobFailure.fail(e.getMessage());
			}
			endJob(jobId, false);
			logger.info(IFS_MOVER_END, pid);
			break;
			
		case STOP:
			jobId = options.getStopId();
			logger.info("IFS_MOVER({}) STOP", pid);

			String pidOfJob = Utils.getDBInstance().getProcessId(jobId);
			if (pidOfJob == null) {
				System.out.println("Can't find pid with jobID : " + jobId);
				logger.error("Can't find pid with jobID : {}", jobId);
				logger.info(IFS_MOVER_END, pid);
				return;
			}

			try {
				if (isProcessOfJob(pidOfJob, jobId, pid)) {
					Process p = Runtime.getRuntime().exec("kill -9 " + pidOfJob);
					p.waitFor();
				} else {
					logger.info("job {} : pid {} is not running this job, skip kill", jobId, pidOfJob);
				}
				Utils.getDBInstance().updateJobState(jobId, type);
			} catch (InterruptedException | IOException e) {
				logger.error("faild stop job : {} - {}", jobId, e.getMessage());
			}
			Utils.getDBInstance().updateJobEnd(jobId);
			logger.info(IFS_MOVER_END, pid);
			break;
			
		case REMOVE:
			logger.info("IFS_MOVER({}) REMOVE", pid);
			jobId = options.getRemoveId();

			Utils.getDBInstance().dropMoveObjectTable(jobId);
			Utils.getDBInstance().dropRerunObjectTable(jobId);
			Utils.getDBInstance().updateJobState(jobId, type);
			logger.info(IFS_MOVER_END, pid);
			break;
			
		case RERUN:
			jobId = options.getRerunId();

			Utils.setJobLogDir(options.getSourceConfPath());
			MDC.put("logFileName", Utils.jobLogFileName(jobId));
			logger.info("IFS_MOVER({}) RERUN START", pid);
			String job_type = Utils.getDBInstance().getJobType(jobId);
			if (job_type == null) {
				logger.error("check job_id({}}) : There is no job.", jobId);
				logger.info("IFS_MOVER({}) RERUN END", pid);
				System.exit(-1);
			}

			String pidOfRunJob = Utils.getDBInstance().getProcessId(jobId);
			
			if (pidOfRunJob != null && isProcessOfJob(pidOfRunJob, jobId, pid)) {
				try {
					Process p = Runtime.getRuntime().exec("kill -9 " + pidOfRunJob);
					p.waitFor();
				} catch (InterruptedException | IOException e) {
					logger.error("faild stop job : {} - {}", jobId, e.getMessage());
				}
			}

			try {
				int job_state = Utils.getDBInstance().getJobState(jobId);

				Utils.getDBInstance().updateJobState(jobId, IMOptions.WORK_TYPE.RERUN);
				if (!Utils.getDBInstance().isExistMoveTable(jobId)) {
					logger.error("check job_id({}) : There is no move table.", jobId);
					System.exit(-1);
				}
				if (Utils.getDBInstance().isExistRerunTable(jobId)) {
					if (job_state == STATE_COMPLETE) {
						// 지난 rerun 이 끝났다: 그 목록이 이제 "지난 목록"이다.
						Utils.getDBInstance().dropMoveObjectTable(jobId);
						Utils.getDBInstance().renameTable(jobId);
					} else {
						// 지난 rerun 이 끝나지 못했다: 그 목록은 버리고 다시 만든다.
						Utils.getDBInstance().dropRerunObjectTable(jobId);
					}
				}
				Utils.getDBInstance().createRerunObjectTable(jobId);

				ObjectMover rerunObjectMover = new ObjectMover.Builder(jobId)
						.sourceConfig(options.getSourceConfig())
						.targetConfig(options.getTargetConfig())
						.moverConfig(config)
						.threadCount(threadCount)
						.type(job_type)
						.isRerun(true)
						// .inventoryFileName(inventoryFileName)
						.build();

				Utils.getDBInstance().updateJobStart(jobId);
				Utils.getDBInstance().setProcessId(jobId, pid);
				Utils.getDBInstance().updateJobRerun(jobId);

				rerunObjectMover.init();
				Utils.getDBInstance().updateJobState(jobId, IMOptions.WORK_TYPE.RERUN_MOVE);
				rerunObjectMover.moveObjects();
			} catch (RuntimeException e) {
				Utils.logging(logger, e);
				JobFailure.fail(e.getMessage());
			}
			endJob(jobId, true);
			logger.info("IFS_MOVER({}) RERUN END", pid);
			break;
			
		case STATUS:
			status(options.getJobId(), options.getSrcBucketName(), options.getDstBucketName());
			
			logger.info("IFS_MOVER({}) STATUS", pid);
			break;

		default:
			System.exit(-1);
		}
	}

	// job 을 끝낸다. 실패했으면(JobFailure) COMPLETE 가 아니라 ERROR 로 남기고 -1 로 끝낸다.
	// 예전에는 DB 오류·작업 스레드 예외가 있어도 COMPLETE 로 끝나서 빠진 객체를 알 수 없었다.
	private static void endJob(String jobId, boolean isRerun) {
		if (JobFailure.isFailed()) {
			logger.error("job {} failed : {}", jobId, JobFailure.reason());
			try {
				Utils.getDBInstance().insertErrorJob(jobId, JobFailure.reason());
				Utils.getDBInstance().updateJobEnd(jobId);
			} catch (RuntimeException e) {
				logger.error("failed to record job error : {}", e.getMessage());
			}
			System.exit(-1);
		}
		if (isRerun) {
			Utils.getDBInstance().deleteRerunTableForDeletedObjects(jobId);
		}
		Utils.getDBInstance().updateJobState(jobId, IMOptions.WORK_TYPE.COMPLETE);
		Utils.getDBInstance().updateJobEnd(jobId);
	}

	private static void status(String markedJobId, String srcBucketName, String dstBucketName) {
		String jobId;
		int jobState;
		String jobType;
		String sourcePoint;
		String targetPoint;
		long objectsCount;
		long objectsSize;
		long movedObjectsCount;
		long movedObjectsSize;
		long failedCount;
		long failedSize;
		long skipObjectsCount;
		long skipObjectsSize;
		long deleteObjectCount;
		long deleteObjectSize;
		String startTime;
		String endTime;
		String errorDesc;
		
		double unitSize = 0.0;
		double unitMove = 0.0;
		double unitFailed = 0.0;
		double unitSkip = 0.0;
		double unitDelete = 0.0;
		double percent = 0.0;
	
		List<HashMap<String, Object>> list;
		if (!Strings.isNullOrEmpty(markedJobId)) {
			list = Utils.getDBInstance().status(markedJobId);
		} else if (!Strings.isNullOrEmpty(srcBucketName) && !Strings.isNullOrEmpty(dstBucketName)) {
			list = Utils.getDBInstance().status(srcBucketName, dstBucketName);
		} else if (!Strings.isNullOrEmpty(srcBucketName)) {
			list = Utils.getDBInstance().statusSrcBucket(srcBucketName);
		} else if (!Strings.isNullOrEmpty(dstBucketName)) {
			list = Utils.getDBInstance().statusDstBucket(dstBucketName);
		} else {
			list = Utils.getDBInstance().status();
		}
	
		if (list == null) {
			System.out.println("No jobs were created.");
			return;
		}
	
		for (HashMap<String, Object> info : list) {
			jobId = String.valueOf((int) info.get(MoverDB.JOB_TABLE_COLUMN_JOB_ID));
			jobState = (int) info.get(MoverDB.JOB_TABLE_COLUMN_JOB_STATE);
			jobType = (String) info.get(MoverDB.JOB_TABLE_COLUMN_JOB_TYPE);
			sourcePoint = (String) info.get(MoverDB.JOB_TABLE_COLUMN_SOURCE_POINT);
			targetPoint = (String) info.get(MoverDB.JOB_TABLE_COLUMN_TARGET_POINT);
			objectsCount = (long) info.get(MoverDB.JOB_TABLE_COLUMN_OBJECTS_COUNT);
			objectsSize = (long) info.get(MoverDB.JOB_TABLE_COLUMN_OBJECTS_SIZE);
			movedObjectsCount = (long) info.get(MoverDB.JOB_TABLE_COLUMN_MOVED_OBJECTS_COUNT);
			movedObjectsSize = (long) info.get(MoverDB.JOB_TABLE_COLUMN_MOVED_OBJECTS_SIZE);
			failedCount = (long) info.get(MoverDB.JOB_TABLE_COLUMN_FAILED_COUNT);
			failedSize = (long) info.get(MoverDB.JOB_TABLE_COLUMN_FAILED_SIZE);
			skipObjectsCount = (long) info.get(MoverDB.JOB_TABLE_COLUMN_SKIP_OBJECTS_COUNT);
			skipObjectsSize = (long) info.get(MoverDB.JOB_TABLE_COLUMN_SKIP_OBJECTS_SIZE);
			deleteObjectCount = (long) info.get(MoverDB.JOB_TABLE_COLUMN_DELETE_OBJECT_COUNT);
			deleteObjectSize = (long) info.get(MoverDB.JOB_TABLE_COLUMN_DELETE_OBJECT_SIZE);
			startTime = (String) info.get(MoverDB.JOB_TABLE_COLUMN_START);
			endTime = (String) info.get(MoverDB.JOB_TABLE_COLUMN_END);
			errorDesc = (String) info.get(MoverDB.JOB_TABLE_COLUMN_ERROR_DESC);
	
			if (jobState == STATE_REMOVE) {
				continue;
			}
	
			switch (jobState) {
			case STATE_INIT:
				System.out.println(JOB_IS + String.format(FORMAT_START, jobId, "INIT...", startTime));
				break;
				
			case STATE_MOVE:
				System.out.println(JOB_IS + String.format(FORMAT_START, jobId, "MOVE...", startTime));
				break;
				
			case STATE_COMPLETE:
				System.out.println(JOB_IS + String.format(FORMAT_START_END, jobId, "COMPLETED", startTime, endTime));
				break;
				
			case STATE_STOP:
				System.out.println(JOB_IS + String.format(FORMAT_START_END, jobId, "STOPPED", startTime, endTime));
				break;
				
			case STATE_RERUN:
				System.out.println(JOB_IS + String.format("%-5s\t%-15s%s", jobId, "RERUN INIT...", startTime));
				break;
				
			case STATE_RERUN_MOVE:
				System.out.println(JOB_IS + String.format(FORMAT_START, jobId, "RERUN MOVE", startTime));
				break;
				
			case STATE_ERROR:
				System.out.println(JOB_IS + String.format(FORMAT_START, jobId, "ERROR", startTime));
				break;
				
			default:
				break;
			}
			
			if (Repository.IFS_FILE.compareToIgnoreCase(jobType) == 0) {
				System.out.println("File : " + String.format("%s -> Object : %s", sourcePoint, targetPoint));
			} else {
				System.out.println("Object : " + String.format("%s -> Object : %s", sourcePoint, targetPoint));
			}
			
			if (jobState == STATE_ERROR) {
				System.out.println("Error : " + errorDesc);
				System.out.println();
				continue;
			}
	
			if (jobState == STATE_INIT) {
				unitSize = (double)objectsSize / UNIT_G;
				if (unitSize > 1.0) {
					System.out.println(String.format(FORMAT_G, PREPARE, objectsCount, unitSize));
				} else {
					unitSize = (double)objectsSize / UNIT_M;
					if (unitSize > 1.0) {
						System.out.println(String.format(FORMAT_M, PREPARE, objectsCount, unitSize));
					} else {
						unitSize = (double)objectsSize / UNIT_K;
						if (unitSize > 1.0) {
							System.out.println(String.format(FORMAT_K, PREPARE, objectsCount, unitSize));
						} else {
							System.out.println(String.format(FORMAT_B, PREPARE, objectsCount, objectsSize));
						}
					}
				}
			} else if (jobState == STATE_RERUN) {
				unitSize = (double)objectsSize / UNIT_G;
				if (unitSize > 1.0) {
					System.out.println(String.format(FORMAT_G, PREPARE, objectsCount, unitSize));
				} else {
					unitSize = (double)objectsSize / UNIT_M;
					if (unitSize > 1.0) {
						System.out.println(String.format(FORMAT_M, PREPARE, objectsCount, unitSize));
					} else {
						unitSize = (double)objectsSize / UNIT_K;
						if (unitSize > 1.0) {
							System.out.println(String.format(FORMAT_K, PREPARE, objectsCount, unitSize));
						} else {
							System.out.println(String.format(FORMAT_B, PREPARE, objectsCount, objectsSize));
						}
					}
				}
				
				if (skipObjectsCount > 0) {
					unitSkip = (double)skipObjectsSize / UNIT_G;
					if (unitSkip > 1.0) {
						System.out.println(String.format(FORMAT_G, SKIPPED, skipObjectsCount, unitSkip));
					} else {
						unitSkip = (double)skipObjectsSize / UNIT_M;
						if (unitSkip > 1.0) {
							System.out.println(String.format(FORMAT_M, SKIPPED, skipObjectsCount, unitSkip));
						} else {
							unitSkip = (double)skipObjectsSize / UNIT_K;
							if (unitSkip > 1.0) {
								System.out.println(String.format(FORMAT_K, SKIPPED, skipObjectsCount, unitSkip));
							} else {
								System.out.println(String.format(FORMAT_B, SKIPPED, skipObjectsCount, skipObjectsSize));
							}
						}
					}
				} else {
					System.out.println(String.format(FORMAT_B, SKIPPED, skipObjectsCount, skipObjectsSize));
				}
				
				if (failedCount > 0) {
					unitFailed = (double)failedSize / UNIT_G;
					if (unitFailed > 1.0) {
						System.out.println(String.format(FORMAT_G, FAILED, failedCount, unitFailed));
					} else {
						unitFailed = (double)failedSize / UNIT_M;
						if (unitFailed > 1.0) {
							System.out.println(String.format(FORMAT_M, FAILED, failedCount, unitFailed));
						} else {
							unitFailed = (double)failedSize / UNIT_K;
							if (unitFailed > 1.0) {
								System.out.println(String.format(FORMAT_K, FAILED, failedCount, unitFailed));
							} else {
								System.out.println(String.format(FORMAT_B, FAILED, failedCount, failedSize));
							}
						}
					}
				} else {
					System.out.println(String.format(FORMAT_B, FAILED, failedCount, failedSize));
				}
			} else {
				if (objectsCount == 0) {
					percent = 0.0;
				} else {
					percent = (((double)skipObjectsSize + (double)movedObjectsSize + failedSize) / objectsSize) * 100;
				}
				
				unitSize = (double)objectsSize / UNIT_G;
				
				if (unitSize > 1.0) {
					unitMove = (double)movedObjectsSize / UNIT_G;
					if (unitMove > 1.0) {
						System.out.println(String.format("%-10s : %14.2f%%\n%-10s : %,14d/ %,10.2fG\n%-10s : %,14d/ %,10.2fG", PROGRESS, percent, TOTAL, objectsCount, unitSize, MOVED, movedObjectsCount, unitMove));
					} else {
						unitMove = (double) movedObjectsSize / UNIT_M;
						if (unitMove > 1.0) {
							System.out.println(String.format("%-10s : %14.2f%%\n%-10s : %,14d/ %,10.2fG\n%-10s : %,14d/ %,10.2fM", PROGRESS, percent, TOTAL, objectsCount, unitSize, MOVED, movedObjectsCount, unitMove));
						} else {
							unitMove = (double) movedObjectsSize / UNIT_K;
							if (unitMove > 1.0) {
								System.out.println(String.format("%-10s : %14.2f%%\n%-10s : %,14d/ %,10.2fG\n%-10s : %,14d/ %,10.2fK", PROGRESS, percent, TOTAL, objectsCount, unitSize, MOVED, movedObjectsCount, unitMove));
							} else {
								System.out.println(String.format("%-10s : %14.2f%%\n%-10s : %,14d/ %,10.2fG\n%-10s : %,14d/ %,10dB", PROGRESS, percent, TOTAL, objectsCount, unitSize, MOVED, movedObjectsCount, movedObjectsSize));
							}
						}
					}
				} else {
					unitSize = (double)objectsSize / UNIT_M;
					if (unitSize > 1.0) {
						unitMove = (double)movedObjectsSize / UNIT_M;
						if (unitMove > 1.0) {
							System.out.println(String.format("%-10s : %14.2f%%\n%-10s : %,14d/ %,10.2fM\n%-10s : %,14d/ %,10.2fM", PROGRESS, percent, TOTAL, objectsCount, unitSize, MOVED, movedObjectsCount, unitMove));
						} else {
							unitMove = (double)movedObjectsSize / UNIT_K;
							if (unitMove > 1.0) {
								System.out.println(String.format("%-10s : %14.2f%%\n%-10s : %,14d/ %,10.2fM\n%-10s : %,14d/ %,10.2fK", PROGRESS, percent, TOTAL, objectsCount, unitSize, MOVED, movedObjectsCount, unitMove));
							} else {
								System.out.println(String.format("%-10s : %14.2f%%\n%-10s : %,14d/ %,10.2fM\n%-10s : %,14d/ %,10dB", PROGRESS, percent, TOTAL, objectsCount, unitSize, MOVED, movedObjectsCount, movedObjectsSize));
							}
						}
					} else {
						unitSize = (double)objectsSize / UNIT_K;
						if (unitSize > 1.0) {
							unitMove = (double)movedObjectsSize / UNIT_K;
							if (unitMove > 1.0) {
								System.out.println(String.format("%-10s : %14.2f%%\n%-10s : %,14d/ %,10.2fK\n%-10s : %,14d/ %,10.2fK", PROGRESS, percent, TOTAL, objectsCount, unitSize, MOVED, movedObjectsCount, unitMove));
							} else {
								System.out.println(String.format("%-10s : %14.2f%%\n%-10s : %,14d/ %,10.2fK\n%-10s : %,14d/ %,10dB", PROGRESS, percent, TOTAL, objectsCount, unitSize, MOVED, movedObjectsCount, movedObjectsSize));
							}
						} else {
							System.out.println(String.format("%-10s : %14.2f%%\n%-10s : %,14d/ %,10dB\n%-10s : %,14d/ %,10dB", PROGRESS, percent, TOTAL, objectsCount, objectsSize, MOVED, movedObjectsCount, movedObjectsSize));
						}
					}
				}
				
				if (skipObjectsCount > 0) {
					unitSkip = (double)skipObjectsSize / UNIT_G;
					if (unitSkip > 1.0) {
						System.out.println(String.format(FORMAT_G, SKIPPED, skipObjectsCount, unitSkip));
					} else {
						unitSkip = (double)skipObjectsSize / UNIT_M;
						if (unitSkip > 1.0) {
							System.out.println(String.format(FORMAT_M, SKIPPED, skipObjectsCount, unitSkip));
						} else {
							unitSkip = (double)skipObjectsSize / UNIT_K;
							if (unitSkip > 1.0) {
								System.out.println(String.format(FORMAT_K, SKIPPED, skipObjectsCount, unitSkip));
							} else {
								System.out.println(String.format(FORMAT_B, SKIPPED, skipObjectsCount, skipObjectsSize));
							}
						}
					}
				} else {
					System.out.println(String.format(FORMAT_B, SKIPPED, skipObjectsCount, skipObjectsSize));
				}
				
				if (failedCount > 0) {
					unitFailed = (double)failedSize / UNIT_G;
					if (unitFailed > 1.0) {
						System.out.println(String.format(FORMAT_G, FAILED, failedCount, unitFailed));
					} else {
						unitFailed = (double)failedSize / UNIT_M;
						if (unitFailed > 1.0) {
							System.out.println(String.format(FORMAT_M, FAILED, failedCount, unitFailed));
						} else {
							unitFailed = (double)failedSize / UNIT_K;
							if (unitFailed > 1.0) {
								System.out.println(String.format(FORMAT_K, FAILED, failedCount, unitFailed));
							} else {
								System.out.println(String.format(FORMAT_B, FAILED, failedCount, failedSize));
							}
						}
					}
				} else {
					System.out.println(String.format(FORMAT_B, FAILED, failedCount, failedSize));
				}

				if (deleteObjectCount > 0) {
					unitDelete = (double)deleteObjectSize / UNIT_G;
					if (unitDelete > 1.0) {
						System.out.println(String.format(FORMAT_G, DELETED, deleteObjectCount, unitDelete));
					} else {
						unitDelete = (double)deleteObjectSize / UNIT_M;
						if (unitDelete > 1.0) {
							System.out.println(String.format(FORMAT_M, DELETED, deleteObjectCount, unitDelete));
						} else {
							unitDelete = (double)deleteObjectSize / UNIT_K;
							if (unitDelete > 1.0) {
								System.out.println(String.format(FORMAT_K, DELETED, deleteObjectCount, unitDelete));
							} else {
								System.out.println(String.format(FORMAT_B, DELETED, deleteObjectCount, deleteObjectSize));
							}
						}
					}
				}
			} 
			System.out.println();
		}
	}

	// ifsmoverRest 가 넘긴 source 설정 파일이면 그 이름의 uuid 를 요청 키(JOB.request_id)로 쓴다.
	// - <job-path>/<uuid>/source-<uuid> : 디렉터리 이름도 uuid 여야 한다. CLI 로 준 source-xxx 파일과 헷갈리지 않기 위해서다.
	// - source-<uuid>                   : 설치 디렉터리에 만드는 ifsmoverRest. 경로 없이 이름만 온다.
	// 둘 다 아니면 null 이다.
	private static String requestIdFromSourceConf(String path) {
		if (path == null) {
			return null;
		}
		if (Utils.jobDirName(path) != null) {
			path = Paths.get(path).getFileName().toString();
		}
		if (!path.startsWith(REST_SOURCE_CONF_PREFIX)) {
			return null;
		}

		String requestId = path.substring(REST_SOURCE_CONF_PREFIX.length());
		if (requestId.isEmpty() || requestId.length() > REQUEST_ID_MAX_LENGTH) {
			return null;
		}
		return requestId;
	}

	// .jobId<uuid> 파일은 옛 ifsmoverRest 호환용이다. job 디렉터리를 쓰는 ifsmoverRest 는 JOB.request_id 로 찾는다.
	// 임시 파일에 다 쓴 뒤 rename 해서, 읽는 쪽이 빈 파일을 보지 않게 한다.
	private static void writeJobID(String jobID, String requestId) {
		if (requestId == null) {
			return;
		}

		File file = new File(JOBID_PATH + requestId);
		File tmp = new File(JOBID_PATH + requestId + ".tmp");
		try {
			try (FileWriter fw = new FileWriter(tmp)) {
				fw.write(jobID);
			}
			Files.move(tmp.toPath(), file.toPath(), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
		} catch (IOException e) {
			// job 은 이미 DB 에 있고 request_id 로 찾을 수 있으니 이어서 진행한다.
			logger.warn("failed to write job id file {} : {}", file.getPath(), e.getMessage());
			tmp.delete();
		}
	}

	// DB 에 남은 pid 를 죽이기 전에 그 프로세스가 정말 이 job 을 돌리는 ifs_mover 인지 /proc 에서 확인한다.
	// pid 는 OS 가 다시 쓰므로, 끝났거나 죽은 job 의 pid 가 지금은 상관없는 프로세스일 수 있다.
	// - ifs-mover.jar 로 돈 java 가 아니면 죽이지 않는다.
	// - rerun 이면 "-rerun=<jobId>", ifsmoverRest 가 띄운 move 면 source-<request_id> 설정 파일을 준 -source= 인자가 있어야 한다.
	// - CLI 로 띄운 move 는 request_id 가 없어 ifs-mover.jar 인지까지만 확인한다.
	private static boolean isProcessOfJob(String pidOfJob, String jobId, String myPid) {
		if (Strings.isNullOrEmpty(pidOfJob) || "0".equals(pidOfJob) || pidOfJob.equals(myPid)) {
			return false;
		}

		byte[] raw;
		try {
			raw = Files.readAllBytes(Paths.get("/proc", pidOfJob, "cmdline"));
		} catch (IOException | java.nio.file.InvalidPathException e) {
			return false;
		}

		String requestId = Utils.getDBInstance().getRequestId(jobId);
		boolean isMover = false;
		boolean isThisJob = false;
		for (String arg : new String(raw, StandardCharsets.UTF_8).split("\0")) {
			if (arg.endsWith(IFS_MOVER_JAR)) {
				isMover = true;
			} else if (arg.equals("-rerun=" + jobId)) {
				isThisJob = true;
			} else if (requestId != null && arg.startsWith(SOURCE_OPTION) && requestId.equals(requestIdFromSourceConf(arg.substring(SOURCE_OPTION.length())))) {
				isThisJob = true;
			}
		}

		if (!isMover) {
			return false;
		}
		return isThisJob || requestId == null;
	}
}

