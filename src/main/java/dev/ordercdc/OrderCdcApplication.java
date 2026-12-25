package dev.ordercdc;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class OrderCdcApplication {

  public static void main(String[] args) {
    SpringApplication.run(OrderCdcApplication.class, args);
  }
}
