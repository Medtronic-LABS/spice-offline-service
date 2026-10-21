package com.mdtlabs.coreplatform.offlineservice.offlinesync.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.testcontainers.containers.PostgreSQLContainer;

import com.mdtlabs.coreplatform.commonservice.common.model.entity.User;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;

/**
 * <p>
 * Integration test (real Postgres, no open session in view, no surrounding transaction) proving that the linked
 * organization ids of a user can be read although {@code User.organizations} is lazy and not readable once the
 * repository call has returned.
 * </p>
 */
@DataJpaTest(properties = {"spring.jpa.open-in-view=false", "spring.jpa.hibernate.ddl-auto=none",
        "spring.sql.init.mode=always", "spring.sql.init.schema-locations=classpath:user-organization-schema.sql"})
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class UserRepositoryIT {

    private static final String POSTGRES_IMAGE = "postgres:15";
    private static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>(POSTGRES_IMAGE);

    private static final long USER_ID = 1L;
    private static final long DELETED_USER_ID = 2L;
    private static final long NO_ORGANIZATION_USER_ID = 3L;
    private static final long UNKNOWN_USER_ID = 99L;
    private static final long FIRST_ORGANIZATION_ID = 10L;
    private static final long SECOND_ORGANIZATION_ID = 20L;

    static {
        POSTGRES.start();
    }

    @DynamicPropertySource
    static void datasourceProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @Autowired
    private UserRepository userRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @BeforeEach
    void seed() {
        jdbcTemplate.update("insert into organization (id) values (?), (?)", FIRST_ORGANIZATION_ID,
                SECOND_ORGANIZATION_ID);
        jdbcTemplate.update("insert into \"user\" (id, is_deleted) values (?, false), (?, true), (?, false)",
                USER_ID, DELETED_USER_ID, NO_ORGANIZATION_USER_ID);
        jdbcTemplate.update("insert into user_organization (user_id, organization_id) values (?, ?), (?, ?), (?, ?)",
                USER_ID, FIRST_ORGANIZATION_ID, USER_ID, SECOND_ORGANIZATION_ID, DELETED_USER_ID,
                FIRST_ORGANIZATION_ID);
    }

    @AfterEach
    void cleanUp() {
        jdbcTemplate.update("delete from user_organization");
        jdbcTemplate.update("delete from \"user\"");
        jdbcTemplate.update("delete from organization");
    }

    @Test
    void findOrganizationIdsByUserIdReturnsLinkedIdsWithoutOpenSession() {
        List<Long> ids = userRepository.findOrganizationIdsByUserId(USER_ID);

        assertEquals(Set.of(FIRST_ORGANIZATION_ID, SECOND_ORGANIZATION_ID), new HashSet<>(ids));
        assertEquals(2, ids.size());
    }

    @Test
    void findOrganizationIdsByUserIdReturnsEmptyForDeletedUnknownAndUnlinkedUsers() {
        assertTrue(userRepository.findOrganizationIdsByUserId(DELETED_USER_ID).isEmpty());
        assertTrue(userRepository.findOrganizationIdsByUserId(UNKNOWN_USER_ID).isEmpty());
        assertTrue(userRepository.findOrganizationIdsByUserId(NO_ORGANIZATION_USER_ID).isEmpty());
    }

    /**
     * Minimal Spring Boot configuration so that the whole application (queues, Feign, schedulers) is not started.
     */
    @SpringBootConfiguration
    @EntityScan(basePackageClasses = {User.class, OfflineSync.class})
    @EnableJpaRepositories(basePackageClasses = UserRepository.class)
    static class TestConfiguration {
    }
}
