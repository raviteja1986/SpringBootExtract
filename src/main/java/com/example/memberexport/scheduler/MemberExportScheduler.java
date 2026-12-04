package com.example.memberexport.scheduler;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.parameters.JobParameters;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;

@Component
public class MemberExportScheduler {
    private static final Logger log = LoggerFactory.getLogger(MemberExportScheduler.class);

    private final JobOperator jobOperator;
    private final Job memberExportJob;

    public MemberExportScheduler(JobOperator jobOperator, Job memberExportJob) {
        this.jobOperator = jobOperator;
        this.memberExportJob = memberExportJob;
    }

    @Scheduled(cron = "${member-export.cron}", zone = "${spring.task.scheduling.time-zone:Asia/Kolkata}")
    public void runDailyMemberExport() {
        try {
            JobParameters parameters = new JobParametersBuilder()
                    .addString("scheduledAt", Instant.now().toString())
                    .toJobParameters();
            log.info("Starting scheduled member export");
            jobOperator.start(memberExportJob, parameters);
        } catch (Exception exception) {
            log.error("Member export job failed to launch", exception);
        }
    }
}
