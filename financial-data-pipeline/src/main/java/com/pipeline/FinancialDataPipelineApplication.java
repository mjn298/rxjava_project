package com.pipeline;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableAsync;

/**
 * Financial Data Pipeline Application
 * 
 * A reactive financial data processing system using RxJava 3.
 * Built for learning reactive programming and distributed systems.
 */
@SpringBootApplication
@EnableAsync
public class FinancialDataPipelineApplication {
    
    public static void main(String[] args) {
        SpringApplication.run(FinancialDataPipelineApplication.class, args);
    }
}