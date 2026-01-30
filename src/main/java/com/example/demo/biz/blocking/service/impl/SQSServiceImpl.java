package com.example.demo.biz.blocking.service.impl;

import com.skytouch.ejemplotaskskytouch.dto.sqs.ProductRequest;
import com.skytouch.ejemplotaskskytouch.dto.sqs.ProductResponse;
import com.skytouch.ejemplotaskskytouch.service.SQSService;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;

import java.util.Map;
import java.util.concurrent.*;

@Slf4j
public class SQSServiceImpl implements SQSService {


    private final Map<String, CompletableFuture<ProductResponse>> productResponseMap = new ConcurrentHashMap<>();


    @PostConstruct
    public void startListener() {
        //new Thread(new SQSListener(this)).start();
    }

    @Override
    public ProductResponse sendAndReceive(ProductRequest productRequest) throws ExecutionException, InterruptedException, TimeoutException {
        CompletableFuture<ProductResponse> future = new CompletableFuture<>();

        productResponseMap.put(productRequest.getCorrelationId(), future);

        log.info("Sent request to SQS");
        //send to SQS productRequest

        return future.get(10, TimeUnit.SECONDS);
    }

    public void onResponseReceived(ProductResponse productResponse) {
        String correlationId = productResponse.getCorrelationId();

        if (productResponseMap.containsKey(correlationId)) {
            productResponseMap.remove(correlationId).complete(productResponse);
            log.info("Waking up thread waiting for {}", correlationId);
        } else {
            log.warn("Nothing waiting for Correlation id {}", correlationId);
        }
    }
}
