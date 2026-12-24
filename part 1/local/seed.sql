-- Синтетичні дані лише для локального запуску. Це не датасет курсу.
CREATE TABLE athlete_bio (
  athlete_id INT PRIMARY KEY,
  name VARCHAR(100),
  sex VARCHAR(1),
  height DECIMAL(5,1),
  weight DECIMAL(5,1),
  country_noc CHAR(3)
);

CREATE TABLE athlete_event_results (
  result_id INT PRIMARY KEY,
  athlete_id INT,
  edition VARCHAR(50),
  sport VARCHAR(50),
  event VARCHAR(100),
  medal VARCHAR(10),
  country_noc CHAR(3)
);

INSERT INTO athlete_bio VALUES
  (1, 'Athlete One', 'M', 180.0, 75.0, 'USA'),
  (2, 'Athlete Two', 'M', 200.0, 100.0, 'USA'),
  (3, 'Athlete Three', 'F', 160.0, 50.0, 'UKR'),
  (4, 'Athlete Four', 'F', NULL, 60.0, 'UKR'),
  (5, 'Athlete Five', 'F', 170.0, 0.0, 'POL'),
  (6, 'Athlete Six', 'M', 175.0, 80.0, 'POL');

INSERT INTO athlete_event_results VALUES
  (1, 1, '2024', 'Swimming', '100m Freestyle', 'Gold', 'USA'),
  (2, 2, '2024', 'Swimming', '100m Freestyle', NULL, 'USA'),
  (3, 3, '2024', 'Swimming', '100m Freestyle', 'Bronze', 'UKR'),
  (4, 4, '2024', 'Swimming', '100m Freestyle', 'Silver', 'UKR'),
  (5, 5, '2024', 'Athletics', '100m', NULL, 'POL'),
  (6, 6, '2024', 'Athletics', '100m', 'Gold', 'POL'),
  (7, 99, '2024', 'Athletics', '100m', 'Gold', 'USA');
