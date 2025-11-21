package com.appsdev.ws.products.service;

import com.appsdev.ws.products.rest.CreateProductRestModel;

public interface ProductService {
    String createProduct(CreateProductRestModel product) throws Exception;
}
