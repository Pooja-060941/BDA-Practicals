CREATE DATABASE IF NOT EXISTS CollegeDB;
USE CollegeDB;
CREATE TABLE IF NOT EXISTS Students (
  Student_ID INT PRIMARY KEY,
  Name VARCHAR(50) NOT NULL,
  Department VARCHAR(20) NOT NULL,
  Age INT CHECK (Age >= 17 AND Age <= 30),
  CGPA DECIMAL(3,2) CHECK (CGPA >= 0.0 AND CGPA <= 10.0)
);
INSERT INTO Students (Student_ID, Name, Department, Age, CGPA) VALUES
(101, 'Ravi', 'CSE', 21, 8.90),
(102, 'Anu', 'ECE', 22, 9.10),
(103, 'Kiran', 'CSE', 21, 8.50),
(104, 'Priya', 'ISE', 20, 9.30),
(105, 'Arjun', 'EEE', 22, 8.70);
SELECT * FROM Students;
SELECT * FROM Students WHERE Department = 'CSE';
SELECT COUNT(*) AS Total_Students FROM Students;
