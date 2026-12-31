package io.github.jvbgomes.hookrelay.destination;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class DestinationRepository {

    private static final String COLUMNS =
            "id, name, url, secret, event_types, active, created_at, updated_at";

    private final JdbcClient jdbc;

    public DestinationRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public Destination insert(String name, String url, String secret, List<String> eventTypes, Instant now) {
        return jdbc.sql("""
                        INSERT INTO destinations (name, url, secret, event_types, created_at, updated_at)
                        VALUES (:name, :url, :secret, :eventTypes, :now, :now)
                        RETURNING %s
                        """.formatted(COLUMNS))
                .param("name", name)
                .param("url", url)
                .param("secret", secret)
                .param("eventTypes", eventTypes.toArray(String[]::new))
                .param("now", Timestamp.from(now))
                .query(DestinationRepository::map)
                .single();
    }

    public Optional<Destination> findById(UUID id) {
        return jdbc.sql("SELECT %s FROM destinations WHERE id = :id".formatted(COLUMNS))
                .param("id", id)
                .query(DestinationRepository::map)
                .optional();
    }

    public List<Destination> findAll() {
        return jdbc.sql("SELECT %s FROM destinations ORDER BY created_at, id".formatted(COLUMNS))
                .query(DestinationRepository::map)
                .list();
    }

    /** Updates only the fields that are not null. Returns empty if the destination does not exist. */
    public Optional<Destination> update(
            UUID id, String name, String url, List<String> eventTypes, Boolean active, Instant now) {
        // The casts tell PostgreSQL the type of a parameter that may be null.
        return jdbc.sql("""
                        UPDATE destinations SET
                            name        = COALESCE(CAST(:name AS text), name),
                            url         = COALESCE(CAST(:url AS text), url),
                            event_types = COALESCE(CAST(:eventTypes AS text[]), event_types),
                            active      = COALESCE(CAST(:active AS boolean), active),
                            updated_at  = :now
                        WHERE id = :id
                        RETURNING %s
                        """.formatted(COLUMNS))
                .param("id", id)
                .param("name", name)
                .param("url", url)
                .param("eventTypes", eventTypes == null ? null : eventTypes.toArray(String[]::new))
                .param("active", active)
                .param("now", Timestamp.from(now))
                .query(DestinationRepository::map)
                .optional();
    }

    private static Destination map(ResultSet rs, int row) throws SQLException {
        return new Destination(
                rs.getObject("id", UUID.class),
                rs.getString("name"),
                rs.getString("url"),
                rs.getString("secret"),
                List.of((String[]) rs.getArray("event_types").getArray()),
                rs.getBoolean("active"),
                rs.getTimestamp("created_at").toInstant(),
                rs.getTimestamp("updated_at").toInstant());
    }
}
