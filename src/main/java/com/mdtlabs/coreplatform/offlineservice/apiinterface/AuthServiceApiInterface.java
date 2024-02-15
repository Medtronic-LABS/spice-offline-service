package com.mdtlabs.coreplatform.offlineservice.apiinterface;

import com.mdtlabs.coreplatform.commonservice.common.Constants;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.ContextsDTO;
import feign.FeignException;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;

@FeignClient(name = "auth-service", url = "${app.auth-service}")
public interface AuthServiceApiInterface {

    @PostMapping("/authenticate")
    public ContextsDTO validateToken(@RequestHeader(Constants.AUTHORIZATION) String token, @RequestHeader(Constants.CLIENT) String client) throws FeignException;
}
