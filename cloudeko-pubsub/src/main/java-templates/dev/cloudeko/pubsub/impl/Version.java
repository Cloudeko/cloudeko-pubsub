package dev.cloudeko.pubsub.impl;

/**
 * The version of the pub/sub service, which the build writes into this class.
 */
final class Version {

  /**
   * The version, such as {@code 0.1.0}.
   */
  static final String VERSION = "${project.version}";

  private Version() {
  }
}
