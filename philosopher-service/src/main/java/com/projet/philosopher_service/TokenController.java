package com.projet.philosopher_service;

import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/tokens")
public class TokenController {

    private final TokenProtocolService tokenService;

    public TokenController(TokenProtocolService tokenService) {
        this.tokenService = tokenService;
    }

    @PostMapping("/request")
    public void receiveRequest(@RequestBody TokenProtocolService.TokenRequest request) {
        tokenService.onReceiveRequest(request);
    }

    @PostMapping("/grant")
    public void receiveToken(@RequestBody TokenProtocolService.TokenTransfer transfer) {
        tokenService.onReceiveToken(transfer);
    }
}