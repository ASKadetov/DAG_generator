/*
    schedule_interval: @daily
    start_time: 04:10
    order: sequential
*/

INSERT INTO users (name, email) VALUES
    ('Alice', 'alice@example.com'),
    ('Bob', 'bob@example.com'),
    ('Charlie', 'charlie@example.com');

INSERT INTO products (name, price, category) VALUES
    ('Laptop', 1200, 'electronics'),
    ('Phone', 800, 'electronics'),
    ('Book', 20, 'education');

INSERT INTO sales (user_id, product_id, quantity, purchase_timestamp) VALUES
    (1, 1, 1, now()),
    (2, 2, 2, now()),
    (3, 3, 3, now());

UPDATE users
SET email = 'alice.new@example.com'
WHERE name = 'Alice';
