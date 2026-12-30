package com.syalioune.tmf688.adapter.storage;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/** PostgreSQL access, available once the schema exists. */
public record Database(JdbcClient jdbc, TransactionTemplate transactions) {
}
