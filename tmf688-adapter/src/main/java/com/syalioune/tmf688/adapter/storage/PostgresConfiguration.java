package com.syalioune.tmf688.adapter.storage;

import javax.sql.DataSource;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DataSourceUtils;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import org.springframework.transaction.support.TransactionTemplate;

import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.zaxxer.hikari.HikariDataSource;

/** Connection pool and schema, only with {@code tmf688.storage.type=postgres}. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnPostgresStorage
class PostgresConfiguration {

    /** Arbitrary but fixed: serialises schema creation between instances starting together. */
    private static final long SCHEMA_LOCK = 6_880_001L;

    @Bean(destroyMethod = "close")
    HikariDataSource tmf688DataSource(Tmf688Properties props) {
        var postgres = props.storage().postgres();
        if (postgres.url() == null || postgres.url().isBlank()) {
            throw new IllegalStateException("tmf688.storage.type=postgres requires tmf688.storage.postgres.url");
        }
        var dataSource = new HikariDataSource();
        dataSource.setPoolName("tmf688");
        dataSource.setJdbcUrl(postgres.url());
        dataSource.setUsername(postgres.username());
        dataSource.setPassword(postgres.password());
        dataSource.setMaximumPoolSize(postgres.maxPoolSize());
        dataSource.setConnectionTimeout(postgres.connectionTimeout().toMillis());
        return dataSource;
    }

    @Bean
    Database tmf688Database(DataSource dataSource, Tmf688Properties props) {
        var transactions = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        var jdbc = JdbcClient.create(dataSource);
        if (props.storage().postgres().initializeSchema()) {
            transactions.executeWithoutResult(status -> {
                jdbc.sql("SELECT pg_advisory_xact_lock(?)").param(SCHEMA_LOCK).query((rs, row) -> 0).list();
                ScriptUtils.executeSqlScript(DataSourceUtils.getConnection(dataSource),
                        new ClassPathResource("tmf688-postgres.sql"));
            });
        }
        return new Database(jdbc, transactions);
    }
}
