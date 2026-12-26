CREATE TABLE customers (
  id         INTEGER PRIMARY KEY,
  first_name VARCHAR(50),
  last_name  VARCHAR(50),
  email      VARCHAR(120)
);

INSERT INTO customers (id, first_name, last_name, email) VALUES
  (1,'Asha','Gurung','asha.gurung@example.com'),
  (2,'Bikash','Thapa','bikash.thapa@example.com'),
  (3,'Chandra','Rai','chandra.rai@example.com'),
  (4,'Deepa','Shrestha','deepa.shrestha@example.com'),
  (5,'Eshan','Karki','eshan.karki@example.com'),
  (6,'Fiona','Lama','fiona.lama@example.com'),
  (7,'Gopal','Adhikari','gopal.adhikari@example.com'),
  (8,'Hira','Magar','hira.magar@example.com'),
  (9,'Ishan','Pradhan','ishan.pradhan@example.com'),
  (10,'Jyoti','Basnet','jyoti.basnet@example.com');


CREATE TABLE addresses (
    id          SERIAL PRIMARY KEY,
    customer_id INT  NOT NULL,
    city        TEXT,
    country     TEXT,
    is_primary  BOOLEAN DEFAULT false
);

INSERT INTO addresses (customer_id, city, country, is_primary) VALUES
 (1, 'Kathmandu', 'NP', true),
 (1, 'Pokhara',   'NP', false),
 (2, 'Berlin',    'DE', true),
 (3, 'Lisbon',    'PT', true),
 (4, 'Austin',    'US', true),
 (4, 'Denver',    'US', false),
 (5, 'Toronto',   'CA', true);