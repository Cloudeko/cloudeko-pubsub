package dev.cloudeko.pubsub.driver;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class BackendSpecificationTest {

  private static final BackendSpecification.Sql SPECIFICATION = new BackendSpecification.Sql("postgresql://db:5432/events",
      "anne", "hunter2");

  @Test
  void neverShowsThePasswordInToString() {
    assertThat(SPECIFICATION.toString()).contains("postgresql://db:5432/events", "anne").doesNotContain("hunter2");
  }

  @Test
  void keysASpecificationByTheSha256OfItsPassword() {
    BackendSpecification key = SPECIFICATION.toKey();

    assertThat(key).isEqualTo(new BackendSpecification.Sql("postgresql://db:5432/events", "anne",
        "f52fbd32b2b3b86ff88ef6c490628285f482af15ddcb29541f94bcf526a3f6c7"));
  }

  @Test
  void givesTheSamePasswordTheSameKey() {
    assertThat(SPECIFICATION.toKey())
        .isEqualTo(new BackendSpecification.Sql("postgresql://db:5432/events", "anne", "hunter2").toKey());
  }

  @Test
  void givesAnotherPasswordAnotherKey() {
    assertThat(SPECIFICATION.toKey())
        .isNotEqualTo(new BackendSpecification.Sql("postgresql://db:5432/events", "anne", "hunter3")
            .toKey());
  }

  @Test
  void keysASpecificationWithoutAPasswordByItself() {
    BackendSpecification.Sql specification = new BackendSpecification.Sql("sqlite:/data/events.db", null, null);

    assertThat(specification.toKey()).isEqualTo(specification);
  }

  @Test
  void keysTheMemoryByItself() {
    assertThat(new BackendSpecification.Memory().toKey()).isEqualTo(new BackendSpecification.Memory());
  }

  @Test
  void namesTheDriverOfItsField() {
    assertThat(new BackendSpecification.Memory().getDriverName()).isEqualTo("memory");
    assertThat(SPECIFICATION.getDriverName()).isEqualTo("sql");
  }
}
