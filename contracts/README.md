# Shared Contracts

This directory contains the official contracts shared across all Smart Hiring System components.

## API Contract

- `smart-hiring-api-v1.md`: The official API Reference (v1).
- This document is the source of truth for API routes, request/response schemas, status codes, and business rules.

## Rules

1. All backend and frontend implementations must follow API Reference v1.
2. Kafka messages and Redis operations must respect the documented contracts.
3. No team member should change the API contract without team agreement.
4. Any approved contract change must be reflected in the documentation and examples.
5. The API implementation must remain compatible with the project's testing and monitoring scripts.
