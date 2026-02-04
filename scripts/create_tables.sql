/*
    schedule_interval: @daily
    start_time: 04:00
*/

CREATE TABLE users (
    id SERIAL PRIMARY KEY,
    name TEXT,
    email TEXT
);

CREATE TABLE products (
    id SERIAL PRIMARY KEY,
    name TEXT,
    price INT,
    category TEXT
);

CREATE TABLE sales (
    id SERIAL,
    user_id INT,
    product_id INT,
    quantity INT,
    purchase_timestamp TIMESTAMP
);