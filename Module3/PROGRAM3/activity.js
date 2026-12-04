// MongoDB Activity 5: Library Database
// Run in mongosh: load("Activity5_libraryDB.js")

use("libraryDB");

db.books.insertMany([
  { bookId: "B101", title: "Database Systems", author: "R. Elmasri", category: "Technology", available: true },
  { bookId: "B102", title: "Computer Networks", author: "A. Tanenbaum", category: "Technology", available: true },
  { bookId: "B103", title: "Wings of Fire", author: "A. P. J. Abdul Kalam", category: "Biography", available: false }
]);

// Display all books
db.books.find();

// Find available books
db.books.find({ available: true });

// Find books in Technology category
db.books.find({ category: "Technology" });

// Mark a book as borrowed
db.books.updateOne(
  { bookId: "B101" },
  { $set: { available: false } }
);

// Count books by category
db.books.aggregate([
  { $group: { _id: "$category", totalBooks: { $sum: 1 } } }
]);

// Verify
db.books.find();
