package com.example.scratch;

import java.io.Serializable;

public record ConversationTurn(String role, String content) implements Serializable {
}
