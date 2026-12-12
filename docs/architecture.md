# Smart Hiring System Architecture

## 1. Overview

Smart Hiring is an event-driven application that receives candidate applications, evaluates candidates against job requirements, and maintains a real-time leaderboard.

The system separates request handling, asynchronous processing, persistent storage, and real-time ranking.

## 2. Backend API

The backend is implemented in Go.

Responsibilities:
- Expose the REST API defined in API Contract v1.
- Validate jobs and candidate applications.
- Manage job and application lifecycle.
- Publish accepted applications to Kafka.
- Provide leaderboard, analytics, and live updates.
- Coordinate communication between system components.

## 3. Database

PostgreSQL stores persistent application data:
- Jobs and their requirements.
- Candidate applications and CV information.
- Scoring results and decisions.
- Persistent job change records.

## 4. Message Broker

Apache Kafka handles asynchronous application processing.

- `applications`: candidate application messages.
- `rescore`: requests to re-evaluate applications after job requirements change.

The application ID is the partition key for application messages.

## 5. Cache and Real-time Ranking

Redis provides:
- Fast leaderboard queries.
- Application processing state.
- Duplicate application protection.
- Score histograms and counters.
- Job change events and live event distribution.

Ranking updates must follow the atomicity requirements in API Contract v1.

## 6. Scoring Engine

The scoring engine evaluates candidates against job requirements.

It calculates:
- Skills match.
- Experience match.
- Education match.
- Text similarity.

The final score and ranking must follow the formula and rules defined in API Contract v1.

The implementation details of text similarity and its dependencies remain subject to the team's technical decision.

## 7. Background Workers

Workers consume application messages from Kafka, process candidate data, calculate scores, and update the relevant storage and ranking information.

Rescoring requests are handled through the documented `rescore` workflow.

## 8. Frontend

The frontend uses HTML, CSS, and Vanilla JavaScript.

The recruiter dashboard communicates with the backend API and displays:
- Jobs and candidate applications.
- Candidate scores and rankings.
- Application decisions.
- Statistics and score distributions.
- Live leaderboard changes using Server-Sent Events (SSE).

## 9. Shared Contract

`contracts/smart-hiring-api-v1.md` is the source of truth for API routes, request and response structures, status codes, business rules, Kafka messages, Redis keys, and database requirements.

All components must remain compatible with this contract.
