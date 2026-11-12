package com.mdtlabs.coreplatform.offlineservice;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.openfeign.EnableFeignClients;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.scheduling.annotation.EnableScheduling;

import com.mdtlabs.coreplatform.commonservice.common.Constants;

import net.javacrumbs.shedlock.spring.annotation.EnableSchedulerLock;

/**
 * <p>
 * Offline service operation performed in this service.
 * </p>
 *
 * @author Gopinath created on Feb 14, 2024.
 */
@EnableFeignClients
@EnableScheduling
@EnableSchedulerLock(defaultLockAtMostFor = "${app.shedlock.default-at-most}")
@SpringBootApplication
@ComponentScan(Constants.PACKAGE_CORE_PLATFORM)
public class OfflineServiceMain {

	public static void main(String[] args) {
		SpringApplication.run(OfflineServiceMain.class, args);
	}

}

