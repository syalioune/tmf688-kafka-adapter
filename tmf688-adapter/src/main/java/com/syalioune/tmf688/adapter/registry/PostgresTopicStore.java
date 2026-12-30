package com.syalioune.tmf688.adapter.registry;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

import com.syalioune.tmf688.adapter.storage.ConditionalOnPostgresStorage;
import com.syalioune.tmf688.adapter.storage.Database;

/** Topic metadata in PostgreSQL: every instance sees every write at once, and names are unique across instances. */
@Component
@ConditionalOnPostgresStorage
class PostgresTopicStore implements TopicStore {

    private static final String SELECT = "SELECT * FROM tmf688_topic ";

    private final JdbcClient jdbc;

    PostgresTopicStore(Database database) {
        this.jdbc = database.jdbc();
    }

    @Override
    public Optional<TopicEntry> findById(String id) {
        return jdbc.sql(SELECT + "WHERE id = ? AND deleted_at IS NULL").param(id)
                .query(PostgresTopicStore::entry).optional();
    }

    @Override
    public List<TopicEntry> findAll() {
        return jdbc.sql(SELECT + "WHERE deleted_at IS NULL ORDER BY created_at, id")
                .query(PostgresTopicStore::entry).list();
    }

    @Override
    public boolean kafkaTopicInUse(String kafkaTopic) {
        return jdbc.sql("SELECT count(*) FROM tmf688_topic WHERE kafka_topic = ? AND deleted_at IS NULL")
                .param(kafkaTopic).query(Long.class).single() > 0;
    }

    @Override
    public Set<String> retiredOwners(String kafkaTopic) {
        return new HashSet<>(jdbc.sql("SELECT tenant FROM tmf688_topic WHERE kafka_topic = ? "
                        + "AND deleted_at IS NOT NULL")
                .param(kafkaTopic).query(String.class).list());
    }

    @Override
    public void save(TopicEntry e) {
        try {
            jdbc.sql("""
                            INSERT INTO tmf688_topic
                                (id, name, content_query, header_query, kafka_topic, created_at, tenant, deleted_at,
                                 entity_type, base_type, schema_location)
                            VALUES (:id, :name, :contentQuery, :headerQuery, :kafkaTopic, :createdAt, :tenant, :deletedAt,
                                 :type, :baseType, :schemaLocation)
                            ON CONFLICT (id) DO UPDATE SET name = excluded.name, content_query = excluded.content_query,
                                header_query = excluded.header_query, kafka_topic = excluded.kafka_topic,
                                tenant = excluded.tenant, deleted_at = excluded.deleted_at,
                                entity_type = excluded.entity_type, base_type = excluded.base_type,
                                schema_location = excluded.schema_location
                            """)
                    .param("id", e.id())
                    .param("name", e.name())
                    .param("contentQuery", e.contentQuery())
                    .param("headerQuery", e.headerQuery())
                    .param("kafkaTopic", e.kafkaTopic())
                    .param("createdAt", timestamp(e.createdAt()))
                    .param("tenant", e.tenant())
                    .param("deletedAt", timestamp(e.deletedAt()))
                    .param("type", e.type())
                    .param("baseType", e.baseType())
                    .param("schemaLocation", e.schemaLocation())
                    .update();
        } catch (DuplicateKeyException ex) {
            throw new DuplicateTopicException(ex);
        }
    }

    @Override
    public void retire(TopicEntry entry, String owner) {
        save(entry.deleted(owner, Instant.now()));
    }

    @Override
    public void delete(String id) {
        jdbc.sql("DELETE FROM tmf688_topic WHERE id = ?").param(id).update();
    }

    @Override
    public boolean isHealthy() {
        try {
            jdbc.sql("SELECT count(*) FROM tmf688_topic WHERE false").query(Long.class).single();
            return true;
        } catch (DataAccessException e) {
            return false;
        }
    }

    private static Timestamp timestamp(Instant instant) {
        return instant == null ? null : Timestamp.from(instant);
    }

    private static Instant instant(ResultSet rs, String column) throws SQLException {
        Timestamp value = rs.getTimestamp(column);
        return value == null ? null : value.toInstant();
    }

    private static TopicEntry entry(ResultSet rs, int row) throws SQLException {
        return new TopicEntry(rs.getString("id"), rs.getString("name"), rs.getString("content_query"),
                rs.getString("header_query"), rs.getString("kafka_topic"), instant(rs, "created_at"),
                rs.getString("tenant"), instant(rs, "deleted_at"), rs.getString("entity_type"),
                rs.getString("base_type"), rs.getString("schema_location"));
    }
}
