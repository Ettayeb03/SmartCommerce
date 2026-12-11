CREATE TABLE IF NOT EXISTS users (
 user_id TEXT PRIMARY KEY, username TEXT NOT NULL UNIQUE, email TEXT NOT NULL UNIQUE,
 password_hash TEXT NOT NULL, role TEXT NOT NULL CHECK (role IN ('admin','analyst')),
 created_at TEXT NOT NULL, is_active INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0,1))
);
CREATE TABLE IF NOT EXISTS customers (
 customer_id TEXT PRIMARY KEY, country TEXT NOT NULL, registration_date TEXT
);
CREATE TABLE IF NOT EXISTS categories (
 category_id TEXT PRIMARY KEY, category_name TEXT NOT NULL UNIQUE, description TEXT
);
CREATE TABLE IF NOT EXISTS products (
 product_id TEXT PRIMARY KEY, product_name TEXT NOT NULL, category_id TEXT NOT NULL REFERENCES categories,
 current_price NUMERIC NOT NULL CHECK (current_price >= 0), stock_quantity INTEGER NOT NULL CHECK (stock_quantity >= 0),
 minimum_stock INTEGER NOT NULL CHECK (minimum_stock >= 0), purchase_cost NUMERIC NOT NULL CHECK (purchase_cost >= 0),
 is_simulated INTEGER NOT NULL DEFAULT 1 CHECK (is_simulated IN (0,1))
);
CREATE TABLE IF NOT EXISTS orders (
 order_id TEXT PRIMARY KEY, customer_id TEXT REFERENCES customers, order_date TEXT NOT NULL,
 status TEXT NOT NULL CHECK (status IN ('completed','returned','cancelled')),
 country TEXT NOT NULL, total_amount NUMERIC NOT NULL, source TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS order_items (
 item_id TEXT PRIMARY KEY, order_id TEXT NOT NULL REFERENCES orders ON DELETE CASCADE,
 product_id TEXT NOT NULL REFERENCES products, quantity INTEGER NOT NULL CHECK (quantity <> 0),
 unit_price NUMERIC NOT NULL CHECK (unit_price >= 0), subtotal NUMERIC NOT NULL
);
CREATE TABLE IF NOT EXISTS customer_segments (
 segment_id TEXT PRIMARY KEY, customer_id TEXT NOT NULL REFERENCES customers ON DELETE CASCADE,
 recency INTEGER NOT NULL, frequency INTEGER NOT NULL, monetary NUMERIC NOT NULL,
 cluster_id INTEGER NOT NULL, segment_name TEXT NOT NULL, prediction_date TEXT NOT NULL, model_version TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS recommendations (
 recommendation_id TEXT PRIMARY KEY, customer_id TEXT NOT NULL REFERENCES customers ON DELETE CASCADE,
 product_id TEXT NOT NULL REFERENCES products ON DELETE CASCADE, recommendation_score NUMERIC NOT NULL,
 recommendation_rank INTEGER NOT NULL, generated_at TEXT NOT NULL, model_version TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS sales_predictions (
 prediction_id TEXT PRIMARY KEY, product_id TEXT REFERENCES products ON DELETE CASCADE,
 category_id TEXT REFERENCES categories ON DELETE CASCADE, prediction_date TEXT NOT NULL,
 predicted_quantity NUMERIC NOT NULL, actual_quantity NUMERIC, model_name TEXT NOT NULL, generated_at TEXT NOT NULL,
 horizon INTEGER NOT NULL DEFAULT 30 CHECK (horizon IN (7,30)),
 CHECK ((product_id IS NOT NULL AND category_id IS NULL) OR (product_id IS NULL AND category_id IS NOT NULL))
);
CREATE TABLE IF NOT EXISTS alerts (
 alert_id TEXT PRIMARY KEY, product_id TEXT NOT NULL REFERENCES products ON DELETE CASCADE,
 alert_type TEXT NOT NULL, message TEXT NOT NULL, severity TEXT NOT NULL CHECK (severity IN ('high','medium','low')),
 created_at TEXT NOT NULL, status TEXT NOT NULL CHECK (status IN ('open','resolved')),
 resolved_at TEXT, open_key TEXT UNIQUE
);
CREATE TABLE IF NOT EXISTS processing_logs (
 log_id TEXT PRIMARY KEY, process_name TEXT NOT NULL, start_time TEXT NOT NULL, end_time TEXT,
 execution_duration NUMERIC, processed_records INTEGER, status TEXT NOT NULL, error_message TEXT, details TEXT
);
CREATE TABLE IF NOT EXISTS stream_events (
 event_id TEXT PRIMARY KEY, event_time TEXT NOT NULL, received_at TEXT NOT NULL, is_valid INTEGER NOT NULL,
 product_id TEXT, status TEXT, quantity INTEGER, amount NUMERIC, rejection TEXT
);
CREATE TABLE IF NOT EXISTS stream_windows (
 window_start TEXT PRIMARY KEY, window_end TEXT NOT NULL, transactions INTEGER NOT NULL,
 quantity INTEGER NOT NULL, revenue NUMERIC NOT NULL, returns INTEGER NOT NULL, cancellations INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS orders_date_idx ON orders(order_date);
CREATE INDEX IF NOT EXISTS orders_customer_idx ON orders(customer_id);
CREATE INDEX IF NOT EXISTS items_order_idx ON order_items(order_id);
CREATE INDEX IF NOT EXISTS items_product_idx ON order_items(product_id);
CREATE INDEX IF NOT EXISTS products_category_idx ON products(category_id);
CREATE INDEX IF NOT EXISTS stream_time_idx ON stream_events(event_time);
CREATE INDEX IF NOT EXISTS segments_version_idx ON customer_segments(model_version, customer_id);
CREATE INDEX IF NOT EXISTS recommendations_version_idx ON recommendations(model_version, customer_id);
