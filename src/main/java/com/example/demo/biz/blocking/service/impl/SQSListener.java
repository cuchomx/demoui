package com.example.demo.biz.blocking.service.impl;

import com.skytouch.ejemplotaskskytouch.dto.sqs.ProductResponse;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.TimeUnit;

@Slf4j
public class SQSListener implements Runnable {

    private final SQSServiceWithWaitImpl sqsService;

    public SQSListener(SQSServiceWithWaitImpl sqsService) {
        this.sqsService = sqsService;
    }

    public void run() {
        while (!Thread.currentThread().isInterrupted()) {
            //Receive message
            try {
                TimeUnit.SECONDS.sleep(4);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
            //message received

            ProductResponse productResponse = new ProductResponse();

            log.info("Received response for {}", productResponse.getCorrelationId());

            sqsService.onResponseReceived(productResponse);
        }
    }

}
