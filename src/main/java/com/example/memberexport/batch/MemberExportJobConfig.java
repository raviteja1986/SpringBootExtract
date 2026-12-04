package com.example.memberexport.batch;

import com.example.memberexport.config.ExportProperties;
import com.example.memberexport.model.Member;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.ExitStatus;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.step.Step;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.listener.StepExecutionListener;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.core.step.StepExecution;
import org.springframework.batch.infrastructure.item.database.JdbcPagingItemReader;
import org.springframework.batch.infrastructure.item.database.Order;
import org.springframework.batch.infrastructure.item.database.support.PostgresPagingQueryProvider;
import org.springframework.batch.infrastructure.item.file.FlatFileItemWriter;
import org.springframework.batch.infrastructure.item.file.MultiResourceItemWriter;
import org.springframework.batch.infrastructure.item.file.builder.FlatFileItemWriterBuilder;
import org.springframework.batch.infrastructure.item.file.builder.MultiResourceItemWriterBuilder;
import org.springframework.batch.infrastructure.item.file.transform.DelimitedLineAggregator;
import org.springframework.batch.infrastructure.item.file.transform.FieldExtractor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.FileSystemResource;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;
import java.nio.file.Files;
import java.util.LinkedHashMap;
import java.util.Map;

@Configuration
public class MemberExportJobConfig {
    private static final Logger log = LoggerFactory.getLogger(MemberExportJobConfig.class);

    @Bean
    public JdbcPagingItemReader<Member> memberReader(
            DataSource dataSource,
            ExportProperties properties
    ) throws Exception {
        PostgresPagingQueryProvider queryProvider = new PostgresPagingQueryProvider();
        queryProvider.setSelectClause("id, firstname, lastname, dateofbirth, gender");
        queryProvider.setFromClause("from member");

        Map<String, Order> sortKeys = new LinkedHashMap<>();
        sortKeys.put("id", Order.ASCENDING);
        queryProvider.setSortKeys(sortKeys);

        JdbcPagingItemReader<Member> reader = new JdbcPagingItemReader<>(dataSource, queryProvider);
        reader.setName("memberPagingReader");
        reader.setPageSize(properties.pageSize());
        reader.setFetchSize(properties.pageSize());
        reader.setRowMapper((rs, rowNum) -> {
            java.sql.Date dob = rs.getDate("dateofbirth");
            return new Member(
                    rs.getLong("id"),
                    rs.getString("firstname"),
                    rs.getString("lastname"),
                    dob == null ? null : dob.toLocalDate(),
                    rs.getString("gender")
            );
        });
        reader.afterPropertiesSet();
        return reader;
    }

    @Bean
    public FlatFileItemWriter<Member> memberFileDelegate() throws Exception {
        FieldExtractor<Member> extractor = member -> new Object[] {
                member.id(),
                member.firstName(),
                member.lastName(),
                member.dateOfBirth() == null ? "" : member.dateOfBirth(),
                member.gender() == null ? "" : member.gender()
        };

        DelimitedLineAggregator<Member> aggregator = new DelimitedLineAggregator<>();
        aggregator.setDelimiter("|");
        aggregator.setFieldExtractor(extractor);

        return new FlatFileItemWriterBuilder<Member>()
                .name("memberPipeDelimitedWriter")
                .lineAggregator(aggregator)
                .headerCallback(writer -> writer.write("id|firstname|lastname|dateofbirth|gender"))
                .encoding("UTF-8")
                .shouldDeleteIfExists(true)
                .append(false)
                .build();
    }

    @Bean
    public MultiResourceItemWriter<Member> memberMultiFileWriter(
            FlatFileItemWriter<Member> memberFileDelegate,
            ExportProperties properties
    ) throws Exception {
        Files.createDirectories(properties.outputDirectory());
        String prefix = "members-" + java.time.LocalDate.now() + "-";
        return new MultiResourceItemWriterBuilder<Member>()
                .name("memberMultiFileWriter")
                .delegate(memberFileDelegate)
                .resource(new FileSystemResource(properties.outputDirectory().resolve(prefix).toFile()))
                .itemCountLimitPerResource(properties.recordsPerFile())
                .resourceSuffixCreator(index -> String.format("%04d.csv", index))
                .build();
    }

    @Bean
    public Step memberExportStep(
            JobRepository jobRepository,
            PlatformTransactionManager transactionManager,
            JdbcPagingItemReader<Member> memberReader,
            MultiResourceItemWriter<Member> memberMultiFileWriter,
            ExportProperties properties
    ) {
        return new StepBuilder("memberExportStep", jobRepository)
                .<Member, Member>chunk(properties.pageSize())
                .transactionManager(transactionManager)
                .reader(memberReader)
                .writer(memberMultiFileWriter)
                .listener(new StepExecutionListener() {
                    @Override
                    public ExitStatus afterStep(StepExecution stepExecution) {
                        log.info("Member export step {}: wrote {} records across CSV file(s); status={}",
                                stepExecution.getStepName(),
                                stepExecution.getWriteCount(),
                                stepExecution.getStatus());
                        return null;
                    }
                })
                .build();
    }

    @Bean
    public Job memberExportJob(JobRepository jobRepository, Step memberExportStep) {
        return new JobBuilder("memberExportJob", jobRepository)
                .start(memberExportStep)
                .build();
    }
}
