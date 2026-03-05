# Scratch Spring

Spring Boot app with Retell custom LLM WebSocket integration.

## Setup

```bash
export OPENAI_API_KEY=your-api-key
```

## Run

```bash
./gradlew bootRun
```

## Retell WebSocket URL

When configuring your Retell agent, use this WebSocket URL:

```
ws://localhost:7999/retell/custom-llm/{callId}
```

For production, replace `localhost` with your deployed host and use `wss://` for secure connections.
