package org.jg.agent;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.config.Configuration;
import org.eclipse.microprofile.config.inject.ConfigProperty;

@ApplicationScoped
public class FlussConnection {
  @ConfigProperty(name = "fraud.fluss.bootstrap")
  String bootstrap;

  private Connection connection;

  @PostConstruct
  void start() {
    Configuration c = new Configuration();
    c.setString("bootstrap.servers", bootstrap);
    connection = ConnectionFactory.createConnection(c);
  }

  public Connection get() {
    return connection;
  }

  @PreDestroy
  void stop() throws Exception {
    if (connection != null) connection.close();
  }
}
