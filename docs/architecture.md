# Smart Hiring System Architecture

## Backend
FastAPI handles REST API requests.

## Database
PostgreSQL stores persistent application data.

## Message Queue
Kafka handles asynchronous application processing.

## Cache and Ranking
Redis manages leaderboard and real-time data.

## Scoring Engine
Python processes CVs and calculates candidate scores.

## Frontend
HTML, CSS, and JavaScript provide the recruiter interface.

## Background Workers
Workers consume Kafka messages and process applications.
