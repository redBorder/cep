package net.redborder.cep.engine;

/** A rule that cannot be added: invalid fields or an invalid execution plan (HTTP 400). */
public class RuleException extends Exception {
    public RuleException(String message) {
        super(message);
    }

    public RuleException(String message, Throwable cause) {
        super(message, cause);
    }
}
