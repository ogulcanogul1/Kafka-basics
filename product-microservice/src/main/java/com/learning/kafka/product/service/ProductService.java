package com.learning.kafka.product.service;

import com.learning.kafka.product.dto.CreateProductDto;

import java.util.concurrent.ExecutionException;

public interface ProductService {

    public String createProduct(CreateProductDto createProductDto) throws ExecutionException, InterruptedException;
}
