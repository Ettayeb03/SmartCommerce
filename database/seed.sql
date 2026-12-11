INSERT INTO categories(category_id, category_name, description)
VALUES ('UNCLASSIFIED','Non classé','Catégorie par défaut des imports sans catégorie')
ON CONFLICT (category_id) DO NOTHING;
INSERT INTO metadata(key,value) VALUES ('revision','initial') ON CONFLICT (key) DO NOTHING;
