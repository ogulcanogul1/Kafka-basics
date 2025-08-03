package com.learning.kafka.product.controller;


import com.learning.kafka.product.dto.CreateProductDto;
import com.learning.kafka.product.dto.ErrorMessage;
import com.learning.kafka.product.service.ProductService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/products")
public class ProductController {


    private final ProductService productService;

    @Autowired
    public ProductController(ProductService productService) {
        this.productService = productService;
    }

    @PostMapping("/create")
    public ResponseEntity<Object> createProduct(@RequestBody CreateProductDto createProductDto){

        String productId = null;
        try {
            productId = productService.createProduct(createProductDto);
        } catch (Exception e) {

            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(new ErrorMessage(e.getMessage(), new java.util.Date(), "Error creating product"));

        }


        return ResponseEntity.status(HttpStatus.CREATED).body(productId);

    }
}
