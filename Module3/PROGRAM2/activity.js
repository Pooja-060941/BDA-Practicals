// MongoDB Activity 3: College Database
// Run in mongosh: load("Activity3_college_db.js")

use("college_db");

db.students.insertMany([
  { usn: "4BI24CS001", name: "Asha", department: "CSE", semester: 5, cgpa: 8.6 },
  { usn: "4BI24CS002", name: "Rahul", department: "ECE", semester: 5, cgpa: 8.1 },
  { usn: "4BI24CS003", name: "Nisha", department: "CSE", semester: 6, cgpa: 9.0 }
]);

// Display all students
db.students.find();

// Find CSE students
db.students.find({ department: "CSE" });

// Sort students by CGPA (highest first)
db.students.find().sort({ cgpa: -1 });

// Update a student's CGPA
db.students.updateOne(
  { usn: "4BI24CS001" },
  { $set: { cgpa: 8.8 } }
);

// Count students in each department
db.students.aggregate([
  { $group: { _id: "$department", studentCount: { $sum: 1 } } }
]);

// Verify
db.students.find();
