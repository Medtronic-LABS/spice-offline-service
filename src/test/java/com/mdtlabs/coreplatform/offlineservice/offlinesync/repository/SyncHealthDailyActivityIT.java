package com.mdtlabs.coreplatform.offlineservice.offlinesync.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.util.Date;
import java.util.List;
import java.util.Map;

import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.data.jpa.repository.support.JpaRepositoryFactory;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.orm.jpa.LocalContainerEntityManagerFactoryBean;
import org.springframework.orm.jpa.vendor.HibernateJpaVendorAdapter;
import org.testcontainers.postgresql.PostgreSQLContainer;

import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.DailyCountProjection;

/**
 * Runs the Sync health per-day queries through real Spring Data repositories against PostgreSQL, because the
 * defect it guards (the {@code day} column not converting to the projection's type) only shows up when a real
 * result row is projected. Not run by surefire's default includes; run with
 * {@code mvn test -Dtest=SyncHealthDailyActivityIT}.
 */
class SyncHealthDailyActivityIT {

    private static final long USER = 458L;
    private static final Date FROM = Date.from(java.time.Instant.parse("2026-12-01T00:00:00Z"));
    /** Late UTC evening, already the next day in Bangladesh: the day must stay the UTC one. */
    private static final String CREATED_AT = "timestamptz '2026-12-29 23:30:00+00'";

    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");

    private static EntityManagerFactory factory;
    private static EntityManager entityManager;

    @BeforeAll
    static void startDatabase() throws SQLException {
        POSTGRES.start();
        LocalContainerEntityManagerFactoryBean bean = new LocalContainerEntityManagerFactoryBean();
        bean.setDataSource(new DriverManagerDataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(),
                POSTGRES.getPassword()));
        bean.setPackagesToScan("com.mdtlabs.coreplatform.offlineservice.common.model",
                "com.mdtlabs.coreplatform.commonservice.common.model.entity");
        bean.setJpaVendorAdapter(new HibernateJpaVendorAdapter());
        bean.setJpaPropertyMap(Map.of("hibernate.hbm2ddl.auto", "create"));
        bean.afterPropertiesSet();
        factory = bean.getObject();
        try (Connection connection = POSTGRES.createConnection("");
             Statement statement = connection.createStatement()) {
            // Hibernate generates a plain timestamp; the real columns (Flyway, user-service) are timestamptz
            statement.execute("ALTER TABLE offline_sync ALTER COLUMN created_at TYPE timestamptz");
            statement.execute("ALTER TABLE offline_sync_log ALTER COLUMN created_at TYPE timestamptz");
            statement.execute("INSERT INTO offline_sync (created_by, updated_by, created_at, updated_at, is_active,"
                    + " is_deleted, status, manual_retry_count) VALUES (" + USER + ", " + USER + ", " + CREATED_AT + ", " + CREATED_AT
                    + ", true, false, 'Success', 0)");
            statement.execute("INSERT INTO offline_sync_log (created_by, updated_by, created_at, updated_at,"
                    + " is_active, is_deleted, method_name) VALUES (" + USER + ", " + USER + ", " + CREATED_AT
                    + ", " + CREATED_AT + ", true, false, 'Offline sync fetch - households')");
        }
        entityManager = factory.createEntityManager();
    }

    @AfterAll
    static void stopDatabase() {
        entityManager.close();
        factory.close();
        POSTGRES.stop();
    }

    @Test
    void dailyUploadsAreProjectedOnTheUtcDay() {
        OfflineSyncRepository repository = new JpaRepositoryFactory(entityManager)
                .getRepository(OfflineSyncRepository.class);

        assertRow(repository.findDailyUploads(USER, FROM), "Success", 0L);
    }

    @Test
    void dailyLogActivityIsProjectedOnTheUtcDay() {
        OfflineSyncLogRepository repository = new JpaRepositoryFactory(entityManager)
                .getRepository(OfflineSyncLogRepository.class);

        assertRow(repository.findDailyActivity(USER, FROM), "Offline sync fetch - households", 1L);
    }

    private static void assertRow(List<DailyCountProjection> rows, String label, long firstTime) {
        assertEquals(1, rows.size());
        DailyCountProjection row = rows.get(0);
        assertEquals(LocalDate.of(2026, 12, 29), row.getDay());
        assertEquals(label, row.getLabel());
        assertEquals(1L, row.getTotal());
        assertEquals(firstTime, row.getFirstTime());
    }
}
