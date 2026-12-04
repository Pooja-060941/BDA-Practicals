# Program 2 — College Student Database Migration (MySQL vs MongoDB)

**Aim:** Store the same five student records in MySQL and MongoDB, query CSE students and count records.

## Prerequisites
- MySQL Community Server 8.x and MySQL Workbench or `mysql` CLI.
- MongoDB Community Server and `mongosh`.
- Start both database services before connecting.

## Run
1. Execute `mysql/student_migration.sql` in MySQL Workbench or `mysql -u root -p < mysql/student_migration.sql`.
2. In a separate terminal run `mongosh < mongodb/student_migration.js`.

## Pseudocode
Create CollegeDB; create a relational Students table with primary key and range checks; insert five records; query all, CSE students and count. Insert equivalent BSON documents in MongoDB; run equivalent find and count queries.

## Expected output
Five student records in each database; CSE query returns Ravi and Kiran; total count is 5.

## Comparison
MySQL: fixed relational schema, DDL constraints and SQL. MongoDB: BSON documents, flexible document structure and MQL.
