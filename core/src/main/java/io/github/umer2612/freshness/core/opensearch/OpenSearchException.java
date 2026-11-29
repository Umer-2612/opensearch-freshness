package io.github.umer2612.freshness.core.opensearch;

/** A failed OpenSearch request, with the status code and response body kept for diagnosis. */
public final class OpenSearchException extends RuntimeException {
  private static final long serialVersionUID = 1L;
  private final int status;
  private final String responseBody;

  public OpenSearchException(String message, int status, String responseBody) {
    super(message + (responseBody == null || responseBody.isBlank() ? "" : ": " + responseBody));
    this.status = status;
    this.responseBody = responseBody;
  }

  public OpenSearchException(String message, int status, String responseBody, Throwable cause) {
    super(message, cause);
    this.status = status;
    this.responseBody = responseBody;
  }

  public int status() {
    return status;
  }

  public String responseBody() {
    return responseBody;
  }
}
