package com.mdtlabs.coreplatform.offlineservice.apiinterface;

import com.mdtlabs.coreplatform.commonservice.common.Constants;
import com.mdtlabs.coreplatform.commonservice.common.model.dto.ContextsDTO;
import feign.FeignException;
import feign.Headers;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.http.ResponseEntity;
import org.springframework.util.MultiValueMap;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;

@FeignClient(name = "auth-service", url = "${app.auth-service}")
public interface AuthServiceApiInterface {

    @PostMapping("/authenticate")
    public ContextsDTO validateToken(@RequestHeader(Constants.AUTHORIZATION) String token, @RequestHeader(Constants.CLIENT) String client) throws FeignException;

    @PostMapping("/session")
    @Headers("Content-Type: application/x-www-form-urlencoded")
    ResponseEntity<String> login(@RequestBody MultiValueMap formData, @RequestHeader String client);
}
