package net.redborder.cep.engine;

/** There is no rule with that id (HTTP 404). */
public class RuleNotFoundException extends Exception {
    public RuleNotFoundException(String message) {
        super(message);
    }
}
