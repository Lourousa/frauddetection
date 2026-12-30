package org.jg.agent;

import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;

@ApplicationScoped
public class InitializeTable {
  @Inject InvestigationRepository repository;

  void start(@Observes StartupEvent event) throws Exception {
    repository.initialize();
  }
}
