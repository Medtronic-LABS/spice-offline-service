package com.mdtlabs.coreplatform.offlineservice.offlinesync.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import com.mdtlabs.coreplatform.commonservice.common.model.entity.User;

/**
 * <p>
 * This is the repository class for communicate link between server side and
 * database. This class used to perform all the role module action in database.
 * In query annotation (nativeQuery = true) the below query perform like SQL.
 * Otherwise its perform like HQL default value for nativeQuery FALSE
 * </p>
 *
 * @author VigneshKumar
 * @since Aug 26, 2022
 */
@Repository
public interface UserRepository extends JpaRepository<User, Long> {

    /**
     * <p>
     *     To get the activated user details by using userId.
     * </p>
     *
     * @param id    user id.
     * @return User     user details
     */
    User findByIdAndIsDeletedFalse(Long id);

}
