INSERT INTO products(id,sku,name,description,price,currency,status,created_at,updated_at) VALUES
('10000000-0000-0000-0000-000000000001','PHONE-001','Smartphone','Seed product',125000,'RUB','active',NOW(),NOW()),
('10000000-0000-0000-0000-000000000002','LAPTOP-001','Laptop','Seed product',250000,'RUB','active',NOW(),NOW()),
('10000000-0000-0000-0000-000000000003','HEADPHONES-001','Headphones','Seed product',15000,'RUB','active',NOW(),NOW()),
('10000000-0000-0000-0000-000000000004','KEYBOARD-001','Keyboard','Seed product',8000,'RUB','active',NOW(),NOW()),
('10000000-0000-0000-0000-000000000005','MONITOR-001','Monitor','Seed product',55000,'RUB','active',NOW(),NOW())
ON CONFLICT (sku) DO NOTHING;
INSERT INTO inventory(product_id,available_quantity,updated_at) SELECT id,100,NOW() FROM products WHERE sku IN ('PHONE-001','LAPTOP-001','HEADPHONES-001','KEYBOARD-001','MONITOR-001') ON CONFLICT(product_id) DO NOTHING;
