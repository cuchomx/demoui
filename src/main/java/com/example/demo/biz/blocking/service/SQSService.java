package com.example.demo.biz.blocking.service;

import com.skytouch.ejemplotaskskytouch.dto.sqs.ProductRequest;
import com.skytouch.ejemplotaskskytouch.dto.sqs.ProductResponse;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

public interface SQSService {
    ProductResponse sendAndReceive(ProductRequest productRequest) throws ExecutionException, InterruptedException, TimeoutException;
}
