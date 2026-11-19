-- Generated from doc/db_structure.sql and config/mysql-shards-to-postgres18-wms.yaml.
-- Run after the CDC sink has created all target tables and completed the initial snapshot.
-- PostgreSQL 18. CREATE INDEX CONCURRENTLY statements must not run inside a transaction.
-- Source UNIQUE indexes on merged shard targets are intentionally regular indexes.
-- IF NOT EXISTS checks the generated index name; review pre-existing differently named indexes first.
-- Target tables: 34; indexes: 147.

-- mem_customer_amaz_order_m (source tables: 10)
-- NOTE: source UNIQUE semantics were removed because this target merges multiple source tables.
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_amaz_order_m_amaz_order_id_sid" ON "StoreServerHaV2"."mem_customer_amaz_order_m" ("amaz_order_id", "sid"); -- source:mem_customer_amaz_order.UKEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_amaz_order_m_uid" ON "StoreServerHaV2"."mem_customer_amaz_order_m" ("uid"); -- source:mem_customer_amaz_order.UID_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_amaz_order_m_last_update_time" ON "StoreServerHaV2"."mem_customer_amaz_order_m" ("last_update_time"); -- source:mem_customer_amaz_order.UPDATE_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_amaz_order_m_create_time" ON "StoreServerHaV2"."mem_customer_amaz_order_m" ("create_time"); -- source:mem_customer_amaz_order.create_time_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_amaz_order_m_uid_create_time" ON "StoreServerHaV2"."mem_customer_amaz_order_m" ("uid", "create_time"); -- query:WMS order tenant/date filter
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_amaz_order_m_uid_amaz_order_id" ON "StoreServerHaV2"."mem_customer_amaz_order_m" ("uid", "amaz_order_id"); -- query:WMS order/outbound correlation
ANALYZE "StoreServerHaV2"."mem_customer_amaz_order_m";

-- mem_customer_amaz_order_item_m (source tables: 10)
-- NOTE: source UNIQUE semantics were removed because this target merges multiple source tables.
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_amaz_order_item_m_amaz_order_id_sid_a_7d5421c4" ON "StoreServerHaV2"."mem_customer_amaz_order_item_m" ("amaz_order_id", "sid", "asin", "sku", "order_item_id", "quantity"); -- source:mem_customer_amaz_order_item.UKEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_amaz_order_item_m_last_update_time" ON "StoreServerHaV2"."mem_customer_amaz_order_item_m" ("last_update_time"); -- source:mem_customer_amaz_order_item.SEL_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_amaz_order_item_m_create_time" ON "StoreServerHaV2"."mem_customer_amaz_order_item_m" ("create_time"); -- source:mem_customer_amaz_order_item.SEL_KEY2
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_amaz_order_item_m_uid" ON "StoreServerHaV2"."mem_customer_amaz_order_item_m" ("uid"); -- source:mem_customer_amaz_order_item.SEL_KEY3
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_amaz_order_item_m_uid_id" ON "StoreServerHaV2"."mem_customer_amaz_order_item_m" ("uid", "id"); -- source:mem_customer_amaz_order_item.idx_uid_id
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_amaz_order_item_m_uid_sid_last_update_acac20f6" ON "StoreServerHaV2"."mem_customer_amaz_order_item_m" ("uid", "sid", "last_update_time", "sku", "amaz_order_id", "asin"); -- source:mem_customer_amaz_order_item_2019.UID_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_amaz_order_item_m_uid_amaz_order_id" ON "StoreServerHaV2"."mem_customer_amaz_order_item_m" ("uid", "amaz_order_id"); -- query:WMS Amazon order-item join
ANALYZE "StoreServerHaV2"."mem_customer_amaz_order_item_m";

-- mem_customer_walmart_order_m (source tables: 10)
-- NOTE: source UNIQUE semantics were removed because this target merges multiple source tables.
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_walmart_order_m_purchase_order_id" ON "StoreServerHaV2"."mem_customer_walmart_order_m" ("purchase_order_id"); -- source:mem_customer_walmart_order.U_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_walmart_order_m_create_time" ON "StoreServerHaV2"."mem_customer_walmart_order_m" ("create_time"); -- source:mem_customer_walmart_order.create_time_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_walmart_order_m_uid" ON "StoreServerHaV2"."mem_customer_walmart_order_m" ("uid"); -- source:mem_customer_walmart_order.S1
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_walmart_order_m_last_update_time" ON "StoreServerHaV2"."mem_customer_walmart_order_m" ("last_update_time"); -- source:mem_customer_walmart_order.S2
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_walmart_order_m_uid_last_update_time_b261dfd6" ON "StoreServerHaV2"."mem_customer_walmart_order_m" ("uid", "last_update_time", "create_time"); -- source:mem_customer_walmart_order_2019.SELECT_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_walmart_order_m_uid_create_time" ON "StoreServerHaV2"."mem_customer_walmart_order_m" ("uid", "create_time"); -- query:WMS Walmart tenant/date filter
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_walmart_order_m_uid_purchase_order_id" ON "StoreServerHaV2"."mem_customer_walmart_order_m" ("uid", "purchase_order_id"); -- query:WMS Walmart/outbound correlation
ANALYZE "StoreServerHaV2"."mem_customer_walmart_order_m";

-- mem_customer_walmart_order_item_m (source tables: 10)
-- NOTE: source UNIQUE semantics were removed because this target merges multiple source tables.
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_walmart_order_item_m_purchase_order_i_38febece" ON "StoreServerHaV2"."mem_customer_walmart_order_item_m" ("purchase_order_id", "line_number"); -- source:mem_customer_walmart_order_item.UKEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_walmart_order_item_m_create_time" ON "StoreServerHaV2"."mem_customer_walmart_order_item_m" ("create_time"); -- source:mem_customer_walmart_order_item.create_time_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_walmart_order_item_m_uid" ON "StoreServerHaV2"."mem_customer_walmart_order_item_m" ("uid"); -- source:mem_customer_walmart_order_item.S1
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_walmart_order_item_m_last_update_time" ON "StoreServerHaV2"."mem_customer_walmart_order_item_m" ("last_update_time"); -- source:mem_customer_walmart_order_item.S2
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_walmart_order_item_m_uid_sid_last_upd_5614440a" ON "StoreServerHaV2"."mem_customer_walmart_order_item_m" ("uid", "sid", "last_update_time", "sku", "purchase_order_id", "wpid", "create_time"); -- source:mem_customer_walmart_order_item_2019.UID_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_walmart_order_item_m_uid_purchase_order_id" ON "StoreServerHaV2"."mem_customer_walmart_order_item_m" ("uid", "purchase_order_id"); -- query:WMS Walmart order-item join
ANALYZE "StoreServerHaV2"."mem_customer_walmart_order_item_m";

-- sys_warehouse_outbound_m (source tables: 17)
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_m_uid" ON "StoreServerHaV2"."sys_warehouse_outbound_m" ("uid"); -- source:mem_supplier_warehouse_outbound.uid_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_m_last_update_time_outbound_sn" ON "StoreServerHaV2"."sys_warehouse_outbound_m" ("last_update_time", "outbound_sn"); -- source:mem_supplier_warehouse_outbound.update_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_m_uid_outbound_id" ON "StoreServerHaV2"."sys_warehouse_outbound_m" ("uid", "outbound_id"); -- source:mem_supplier_warehouse_outbound.idx_mem_supplier_warehouse_outbound_k1
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_m_wh_id_create_time_outbound_id" ON "StoreServerHaV2"."sys_warehouse_outbound_m" ("wh_id", "create_time", "outbound_id"); -- source:mem_supplier_warehouse_outbound.idx_mem_supplier_warehouse_outbound_k2
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_m_type_outbound_id" ON "StoreServerHaV2"."sys_warehouse_outbound_m" ("type", "outbound_id"); -- source:mem_supplier_warehouse_outbound.idx_mem_supplier_warehouse_outbound_k3
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_m_last_update_time" ON "StoreServerHaV2"."sys_warehouse_outbound_m" ("last_update_time"); -- source:sys_warehouse_outbound.update_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_m_outbound_sn_create_time" ON "StoreServerHaV2"."sys_warehouse_outbound_m" ("outbound_sn", "create_time"); -- source:sys_warehouse_outbound.SELECT_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_m_outbound_sn" ON "StoreServerHaV2"."sys_warehouse_outbound_m" ("outbound_sn"); -- source:thd_warehouse_outbound.SELECT_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_m_uid_amaz_order_id_type_state" ON "StoreServerHaV2"."sys_warehouse_outbound_m" ("uid", "amaz_order_id", "type", "state"); -- query:WMS outbound existence/filter query
ANALYZE "StoreServerHaV2"."sys_warehouse_outbound_m";

-- sys_warehouse_outbound_tracking_m (source tables: 10)
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_tracking_m_uid_outbound_id_7179bc9e" ON "StoreServerHaV2"."sys_warehouse_outbound_tracking_m" ("uid", "outbound_id", "tracking_number", "delete"); -- source:mem_supplier_warehouse_outbound_tracking.idx_mem_supplier_warehouse_outbound_tracking_k1
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_tracking_m_wh_id_last_updat_623a5026" ON "StoreServerHaV2"."sys_warehouse_outbound_tracking_m" ("wh_id", "last_update_time", "outbound_id", "tracking_number", "delete"); -- source:mem_supplier_warehouse_outbound_tracking.idx_mem_supplier_warehouse_outbound_tracking_k2
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_tracking_m_last_update_time" ON "StoreServerHaV2"."sys_warehouse_outbound_tracking_m" ("last_update_time"); -- source:sys_warehouse_outbound_tracking.SELECT_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_tracking_m_uid_last_update_e49355f5" ON "StoreServerHaV2"."sys_warehouse_outbound_tracking_m" ("uid", "last_update_time", "outbound_id", "tracking_number", "delete"); -- source:thd_warehouse_outbound_tracking.idx_thd_warehouse_outbound_tracking_k1
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_tracking_m_uid_outbound_id" ON "StoreServerHaV2"."sys_warehouse_outbound_tracking_m" ("uid", "outbound_id"); -- query:WMS outbound tracking join
ANALYZE "StoreServerHaV2"."sys_warehouse_outbound_tracking_m";

-- sys_warehouse_outbound_upload_file_record_m (source tables: 17)
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_upload_file_record_m_uid_id" ON "StoreServerHaV2"."sys_warehouse_outbound_upload_file_record_m" ("uid", "id"); -- source:mem_supplier_warehouse_outbound_upload_file_record.idx_mem_supplier_warehouse_outbound_upload_file_record_k1
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_upload_file_record_m_wh_id_3a1b84fb" ON "StoreServerHaV2"."sys_warehouse_outbound_upload_file_record_m" ("wh_id", "last_update_time", "id"); -- source:mem_supplier_warehouse_outbound_upload_file_record.idx_mem_supplier_warehouse_outbound_upload_file_record_k2
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_upload_file_record_m_uid" ON "StoreServerHaV2"."sys_warehouse_outbound_upload_file_record_m" ("uid"); -- source:sys_warehouse_outbound_upload_file_record.uid_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_upload_file_record_m_last_u_9917ea8c" ON "StoreServerHaV2"."sys_warehouse_outbound_upload_file_record_m" ("last_update_time"); -- source:sys_warehouse_outbound_upload_file_record.update_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_upload_file_record_m_last_u_f3544854" ON "StoreServerHaV2"."sys_warehouse_outbound_upload_file_record_m" ("last_update_time", "id"); -- source:sys_warehouse_outbound_upload_file_record.idx_sys_warehouse_outbound_upload_file_record_k1
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_upload_file_record_m_uid_la_4b45a4b1" ON "StoreServerHaV2"."sys_warehouse_outbound_upload_file_record_m" ("uid", "last_update_time", "id"); -- source:thd_warehouse_outbound_upload_file_record.idx_thd_warehouse_outbound_upload_file_record_k1
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_upload_file_record_m_uid_outbound_id" ON "StoreServerHaV2"."sys_warehouse_outbound_upload_file_record_m" ("uid", "outbound_id"); -- query:WMS upload-file join
ANALYZE "StoreServerHaV2"."sys_warehouse_outbound_upload_file_record_m";

-- sys_warehouse_outbound_product_m (source tables: 17)
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_product_m_uid_outbound_id_upc" ON "StoreServerHaV2"."sys_warehouse_outbound_product_m" ("uid", "outbound_id", "upc"); -- source:mem_supplier_warehouse_outbound_product.idx_mem_supplier_warehouse_outbound_product_k1
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_product_m_wh_id_last_update_32d6a3c1" ON "StoreServerHaV2"."sys_warehouse_outbound_product_m" ("wh_id", "last_update_time", "outbound_id", "upc"); -- source:mem_supplier_warehouse_outbound_product.idx_mem_supplier_warehouse_outbound_product_k2
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_product_m_uid" ON "StoreServerHaV2"."sys_warehouse_outbound_product_m" ("uid"); -- source:sys_warehouse_outbound_product.uid_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_product_m_last_update_time" ON "StoreServerHaV2"."sys_warehouse_outbound_product_m" ("last_update_time"); -- source:sys_warehouse_outbound_product.update_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_product_m_last_update_time_fa4e3750" ON "StoreServerHaV2"."sys_warehouse_outbound_product_m" ("last_update_time", "outbound_id", "upc"); -- source:sys_warehouse_outbound_product.idx_sys_warehouse_outbound_product_k1
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_product_m_uid_last_update_t_567fd222" ON "StoreServerHaV2"."sys_warehouse_outbound_product_m" ("uid", "last_update_time", "outbound_id", "upc"); -- source:thd_warehouse_outbound_product.idx_thd_warehouse_outbound_product_k1
ANALYZE "StoreServerHaV2"."sys_warehouse_outbound_product_m";

-- sys_warehouse_outbound_sn_record_m (source tables: 18)
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_sn_record_m_uid" ON "StoreServerHaV2"."sys_warehouse_outbound_sn_record_m" ("uid"); -- source:mem_supplier_warehouse_outbound_sn_record.uid_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_sn_record_m_last_update_time" ON "StoreServerHaV2"."sys_warehouse_outbound_sn_record_m" ("last_update_time"); -- source:mem_supplier_warehouse_outbound_sn_record.update_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_sn_record_m_uid_id" ON "StoreServerHaV2"."sys_warehouse_outbound_sn_record_m" ("uid", "id"); -- source:mem_supplier_warehouse_outbound_sn_record.idx_mem_supplier_warehouse_outbound_sn_record_k1
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_sn_record_m_wh_id_id" ON "StoreServerHaV2"."sys_warehouse_outbound_sn_record_m" ("wh_id", "id"); -- source:mem_supplier_warehouse_outbound_sn_record.idx_mem_supplier_warehouse_outbound_sn_record_k2
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_sn_record_m_last_update_time_id" ON "StoreServerHaV2"."sys_warehouse_outbound_sn_record_m" ("last_update_time", "id"); -- source:sys_warehouse_outbound_sn_record.idx_sys_warehouse_outbound_sn_record_k1
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_sn_record_m_uid_last_update_time_id" ON "StoreServerHaV2"."sys_warehouse_outbound_sn_record_m" ("uid", "last_update_time", "id"); -- source:thd_warehouse_outbound_sn_record.idx_thd_warehouse_outbound_sn_record_k1
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_sn_record_m_uid_outbound_id" ON "StoreServerHaV2"."sys_warehouse_outbound_sn_record_m" ("uid", "outbound_id"); -- query:WMS serial-number join
ANALYZE "StoreServerHaV2"."sys_warehouse_outbound_sn_record_m";

-- sys_warehouse_outbound_product_bo_sn_m (source tables: 9)
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_product_bo_sn_m_uid" ON "StoreServerHaV2"."sys_warehouse_outbound_product_bo_sn_m" ("uid"); -- source:sys_warehouse_outbound_product_bo_sn.uid_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_product_bo_sn_m_last_update_time" ON "StoreServerHaV2"."sys_warehouse_outbound_product_bo_sn_m" ("last_update_time"); -- source:sys_warehouse_outbound_product_bo_sn.update_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_product_bo_sn_m_last_update_e73fcefe" ON "StoreServerHaV2"."sys_warehouse_outbound_product_bo_sn_m" ("last_update_time", "outbound_id", "upc", "bo_sn"); -- source:sys_warehouse_outbound_product_bo_sn.idx_sys_warehouse_outbound_product_bo_sn_k1
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_product_bo_sn_m_uid_last_up_de867a79" ON "StoreServerHaV2"."sys_warehouse_outbound_product_bo_sn_m" ("uid", "last_update_time", "outbound_id", "upc", "bo_sn"); -- source:thd_warehouse_outbound_product_bo_sn.idx_thd_warehouse_outbound_product_bo_sn_k1
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_warehouse_outbound_product_bo_sn_m_uid_outboun_0d57dd97" ON "StoreServerHaV2"."sys_warehouse_outbound_product_bo_sn_m" ("uid", "outbound_id", "upc", "delete"); -- query:WMS BO serial-number join
ANALYZE "StoreServerHaV2"."sys_warehouse_outbound_product_bo_sn_m";

-- mem_customer_amaz_order_item_gift (source tables: 1)
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_amaz_order_item_gift_uid" ON "StoreServerHaV2"."mem_customer_amaz_order_item_gift" ("uid"); -- source:mem_customer_amaz_order_item_gift.uid_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_amaz_order_item_gift_last_update_time" ON "StoreServerHaV2"."mem_customer_amaz_order_item_gift" ("last_update_time"); -- source:mem_customer_amaz_order_item_gift.update_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_amaz_order_item_gift_uid_last_update_time" ON "StoreServerHaV2"."mem_customer_amaz_order_item_gift" ("uid", "last_update_time"); -- source:mem_customer_amaz_order_item_gift.idx_uid_last_update
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_amaz_order_item_gift_uid_last_update_5b3dbd42" ON "StoreServerHaV2"."mem_customer_amaz_order_item_gift" ("uid", "last_update_time", "id", "upc"); -- source:mem_customer_amaz_order_item_gift.idx_mem_customer_amaz_order_item_gift_k1
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_amaz_order_item_gift_uid_id" ON "StoreServerHaV2"."mem_customer_amaz_order_item_gift" ("uid", "id"); -- query:WMS Amazon gift join
ANALYZE "StoreServerHaV2"."mem_customer_amaz_order_item_gift";

-- mem_customer_amaz_shop (source tables: 1)
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS "uq_mem_customer_amaz_shop_seller_id" ON "StoreServerHaV2"."mem_customer_amaz_shop" ("seller_id"); -- source:mem_customer_amaz_shop.U_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_amaz_shop_uid_sid" ON "StoreServerHaV2"."mem_customer_amaz_shop" ("uid", "sid"); -- query:WMS Amazon shop join
ANALYZE "StoreServerHaV2"."mem_customer_amaz_shop";

-- mem_customer_amaz_order_tracking (source tables: 1)
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_amaz_order_tracking_amaz_order_id" ON "StoreServerHaV2"."mem_customer_amaz_order_tracking" ("amaz_order_id"); -- source:mem_customer_amaz_order_tracking.SEL1
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_amaz_order_tracking_uid" ON "StoreServerHaV2"."mem_customer_amaz_order_tracking" ("uid"); -- source:mem_customer_amaz_order_tracking.SEL2
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_amaz_order_tracking_tracking_number" ON "StoreServerHaV2"."mem_customer_amaz_order_tracking" ("tracking_number"); -- source:mem_customer_amaz_order_tracking.SEL3
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_amaz_order_tracking_uid_amaz_order_id" ON "StoreServerHaV2"."mem_customer_amaz_order_tracking" ("uid", "amaz_order_id"); -- query:WMS order tracking join
ANALYZE "StoreServerHaV2"."mem_customer_amaz_order_tracking";

-- mem_customer_walmart_order_item_gift (source tables: 1)
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_walmart_order_item_gift_uid" ON "StoreServerHaV2"."mem_customer_walmart_order_item_gift" ("uid"); -- source:mem_customer_walmart_order_item_gift.uid_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_walmart_order_item_gift_last_update_time" ON "StoreServerHaV2"."mem_customer_walmart_order_item_gift" ("last_update_time"); -- source:mem_customer_walmart_order_item_gift.update_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_walmart_order_item_gift_uid_last_upda_da128b17" ON "StoreServerHaV2"."mem_customer_walmart_order_item_gift" ("uid", "last_update_time", "id", "upc"); -- source:mem_customer_walmart_order_item_gift.idx_mem_customer_walmart_order_item_gift_k1
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_walmart_order_item_gift_uid_id" ON "StoreServerHaV2"."mem_customer_walmart_order_item_gift" ("uid", "id"); -- query:WMS Walmart gift join
ANALYZE "StoreServerHaV2"."mem_customer_walmart_order_item_gift";

-- mem_customer_walmart_shop (source tables: 1)
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS "uq_mem_customer_walmart_shop_client_id" ON "StoreServerHaV2"."mem_customer_walmart_shop" ("client_id"); -- source:mem_customer_walmart_shop.U_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_walmart_shop_uid_closed_order_event_state" ON "StoreServerHaV2"."mem_customer_walmart_shop" ("uid", "closed", "order_event_state"); -- source:mem_customer_walmart_shop.SELECT_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_walmart_shop_uid_sid" ON "StoreServerHaV2"."mem_customer_walmart_shop" ("uid", "sid"); -- query:WMS Walmart shop join
ANALYZE "StoreServerHaV2"."mem_customer_walmart_shop";

-- mem_customer_ship_station_order (source tables: 1)
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS "uq_mem_customer_ship_station_order_order_id" ON "StoreServerHaV2"."mem_customer_ship_station_order" ("order_id"); -- source:mem_customer_ship_station_order.U_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_ship_station_order_create_time" ON "StoreServerHaV2"."mem_customer_ship_station_order" ("create_time"); -- source:mem_customer_ship_station_order.create_time_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_ship_station_order_last_update_time" ON "StoreServerHaV2"."mem_customer_ship_station_order" ("last_update_time"); -- source:mem_customer_ship_station_order.SELECT_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_ship_station_order_uid_create_time" ON "StoreServerHaV2"."mem_customer_ship_station_order" ("uid", "create_time"); -- query:WMS ShipStation tenant/date filter
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_ship_station_order_uid_order_no" ON "StoreServerHaV2"."mem_customer_ship_station_order" ("uid", "order_no"); -- query:WMS ShipStation/outbound correlation
ANALYZE "StoreServerHaV2"."mem_customer_ship_station_order";

-- mem_customer_ship_station_order_item (source tables: 1)
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS "uq_mem_customer_ship_station_order_item_order_id_order_item_id" ON "StoreServerHaV2"."mem_customer_ship_station_order_item" ("order_id", "order_item_id"); -- source:mem_customer_ship_station_order_item.UKEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_ship_station_order_item_create_time" ON "StoreServerHaV2"."mem_customer_ship_station_order_item" ("create_time"); -- source:mem_customer_ship_station_order_item.create_time_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_ship_station_order_item_last_update_time" ON "StoreServerHaV2"."mem_customer_ship_station_order_item" ("last_update_time"); -- source:mem_customer_ship_station_order_item.UID_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_ship_station_order_item_uid_order_id" ON "StoreServerHaV2"."mem_customer_ship_station_order_item" ("uid", "order_id"); -- query:WMS ShipStation order-item join
ANALYZE "StoreServerHaV2"."mem_customer_ship_station_order_item";

-- mem_customer_ship_station_order_item_gift (source tables: 1)
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_ship_station_order_item_gift_uid" ON "StoreServerHaV2"."mem_customer_ship_station_order_item_gift" ("uid"); -- source:mem_customer_ship_station_order_item_gift.uid_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_ship_station_order_item_gift_last_update_time" ON "StoreServerHaV2"."mem_customer_ship_station_order_item_gift" ("last_update_time"); -- source:mem_customer_ship_station_order_item_gift.update_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_ship_station_order_item_gift_uid_id" ON "StoreServerHaV2"."mem_customer_ship_station_order_item_gift" ("uid", "id"); -- query:WMS ShipStation gift join
ANALYZE "StoreServerHaV2"."mem_customer_ship_station_order_item_gift";

-- mem_customer_ship_station_shop (source tables: 1)
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_ship_station_shop_uid" ON "StoreServerHaV2"."mem_customer_ship_station_shop" ("uid"); -- source:mem_customer_ship_station_shop.SELECT_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_ship_station_shop_uid_sid" ON "StoreServerHaV2"."mem_customer_ship_station_shop" ("uid", "sid"); -- query:WMS ShipStation shop join
ANALYZE "StoreServerHaV2"."mem_customer_ship_station_shop";

-- mem_customer_best_buy_order (source tables: 1)
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS "uq_mem_customer_best_buy_order_order_id" ON "StoreServerHaV2"."mem_customer_best_buy_order" ("order_id"); -- source:mem_customer_best_buy_order.U_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_best_buy_order_create_time" ON "StoreServerHaV2"."mem_customer_best_buy_order" ("create_time"); -- source:mem_customer_best_buy_order.create_time_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_best_buy_order_last_update_time" ON "StoreServerHaV2"."mem_customer_best_buy_order" ("last_update_time"); -- source:mem_customer_best_buy_order.SELECT_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_best_buy_order_uid_create_time" ON "StoreServerHaV2"."mem_customer_best_buy_order" ("uid", "create_time"); -- query:WMS BestBuy tenant/date filter
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_best_buy_order_uid_order_no" ON "StoreServerHaV2"."mem_customer_best_buy_order" ("uid", "order_no"); -- query:WMS BestBuy/outbound correlation
ANALYZE "StoreServerHaV2"."mem_customer_best_buy_order";

-- mem_customer_best_buy_order_item (source tables: 1)
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS "uq_mem_customer_best_buy_order_item_order_id_order_item_id" ON "StoreServerHaV2"."mem_customer_best_buy_order_item" ("order_id", "order_item_id"); -- source:mem_customer_best_buy_order_item.UKEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_best_buy_order_item_create_time" ON "StoreServerHaV2"."mem_customer_best_buy_order_item" ("create_time"); -- source:mem_customer_best_buy_order_item.create_time_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_best_buy_order_item_last_update_time" ON "StoreServerHaV2"."mem_customer_best_buy_order_item" ("last_update_time"); -- source:mem_customer_best_buy_order_item.UID_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_best_buy_order_item_uid_order_id" ON "StoreServerHaV2"."mem_customer_best_buy_order_item" ("uid", "order_id"); -- query:WMS BestBuy order-item join
ANALYZE "StoreServerHaV2"."mem_customer_best_buy_order_item";

-- mem_customer_best_buy_order_item_gift (source tables: 1)
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_best_buy_order_item_gift_uid" ON "StoreServerHaV2"."mem_customer_best_buy_order_item_gift" ("uid"); -- source:mem_customer_best_buy_order_item_gift.uid_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_best_buy_order_item_gift_last_update_time" ON "StoreServerHaV2"."mem_customer_best_buy_order_item_gift" ("last_update_time"); -- source:mem_customer_best_buy_order_item_gift.update_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_best_buy_order_item_gift_uid_id" ON "StoreServerHaV2"."mem_customer_best_buy_order_item_gift" ("uid", "id"); -- query:WMS BestBuy gift join
ANALYZE "StoreServerHaV2"."mem_customer_best_buy_order_item_gift";

-- mem_customer_best_buy_shop (source tables: 1)
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_best_buy_shop_uid" ON "StoreServerHaV2"."mem_customer_best_buy_shop" ("uid"); -- source:mem_customer_best_buy_shop.SELECT_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_best_buy_shop_uid_sid" ON "StoreServerHaV2"."mem_customer_best_buy_shop" ("uid", "sid"); -- query:WMS BestBuy shop join
ANALYZE "StoreServerHaV2"."mem_customer_best_buy_shop";

-- mem_customer_market_order_address_info (source tables: 1)
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_market_order_address_info_order_id" ON "StoreServerHaV2"."mem_customer_market_order_address_info" ("order_id"); -- source:mem_customer_market_order_address_info.o_idx
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_market_order_address_info_order_no" ON "StoreServerHaV2"."mem_customer_market_order_address_info" ("order_no"); -- source:mem_customer_market_order_address_info.o_idx2
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_market_order_address_info_create_time" ON "StoreServerHaV2"."mem_customer_market_order_address_info" ("create_time"); -- source:mem_customer_market_order_address_info.o_idx3
ANALYZE "StoreServerHaV2"."mem_customer_market_order_address_info";

-- mem_customer_market_order_item (source tables: 1)
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS "uq_mem_customer_market_order_item_order_id_order_item_id" ON "StoreServerHaV2"."mem_customer_market_order_item" ("order_id", "order_item_id"); -- source:mem_customer_market_order_item.UKEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_market_order_item_create_time" ON "StoreServerHaV2"."mem_customer_market_order_item" ("create_time"); -- source:mem_customer_market_order_item.create_time_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_market_order_item_last_update_time" ON "StoreServerHaV2"."mem_customer_market_order_item" ("last_update_time"); -- source:mem_customer_market_order_item.UID_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_market_order_item_order_no" ON "StoreServerHaV2"."mem_customer_market_order_item" ("order_no"); -- source:mem_customer_market_order_item.SEL_KEY
ANALYZE "StoreServerHaV2"."mem_customer_market_order_item";

-- mem_customer_data (source tables: 1)
ANALYZE "StoreServerHaV2"."mem_customer_data";

-- mem_customer_product (source tables: 1)
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS "uq_mem_customer_product_upc_uid" ON "StoreServerHaV2"."mem_customer_product" ("upc", "uid"); -- source:mem_customer_product.u_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_product_uid_last_update_time" ON "StoreServerHaV2"."mem_customer_product" ("uid", "last_update_time"); -- source:mem_customer_product.s_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_product_active" ON "StoreServerHaV2"."mem_customer_product" ("active"); -- source:mem_customer_product.SEL_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_product_uid_id" ON "StoreServerHaV2"."mem_customer_product" ("uid", "id"); -- source:mem_customer_product.idx_uid_id
ANALYZE "StoreServerHaV2"."mem_customer_product";

-- mem_customer_product_upc_code (source tables: 1)
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS "uq_mem_customer_product_upc_code_upc_code_uid" ON "StoreServerHaV2"."mem_customer_product_upc_code" ("upc_code", "uid"); -- source:mem_customer_product_upc_code.U_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_product_upc_code_uid" ON "StoreServerHaV2"."mem_customer_product_upc_code" ("uid"); -- source:mem_customer_product_upc_code.uid_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_product_upc_code_last_update_time" ON "StoreServerHaV2"."mem_customer_product_upc_code" ("last_update_time"); -- source:mem_customer_product_upc_code.last_update_time_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_product_upc_code_uid_id" ON "StoreServerHaV2"."mem_customer_product_upc_code" ("uid", "id"); -- source:mem_customer_product_upc_code.idx_uid_id
ANALYZE "StoreServerHaV2"."mem_customer_product_upc_code";

-- sys_product (source tables: 1)
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS "uq_sys_product_upc" ON "StoreServerHaV2"."sys_product" ("upc"); -- source:sys_product.u_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_product_upc_update_inbound_last_update_time" ON "StoreServerHaV2"."sys_product" ("upc", "update_inbound", "last_update_time"); -- source:sys_product.SELECT_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_product_last_update_time" ON "StoreServerHaV2"."sys_product" ("last_update_time"); -- source:sys_product.SEL_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_sys_product_active" ON "StoreServerHaV2"."sys_product" ("active"); -- source:sys_product.SEL_KEY2
ANALYZE "StoreServerHaV2"."sys_product";

-- mem_ups_capital (source tables: 1)
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_ups_capital_uid_outbound_id" ON "StoreServerHaV2"."mem_ups_capital" ("uid", "outbound_id"); -- query:WMS UPS Capital join
ANALYZE "StoreServerHaV2"."mem_ups_capital";

-- mem_customer_tracking (source tables: 1)
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_tracking_tracking_number_last_update_911e92f9" ON "StoreServerHaV2"."mem_customer_tracking" ("tracking_number", "last_update_time", "uid", "create_time"); -- source:mem_customer_tracking.SELECT_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_tracking_uid" ON "StoreServerHaV2"."mem_customer_tracking" ("uid"); -- source:mem_customer_tracking.SEL1
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_tracking_create_time" ON "StoreServerHaV2"."mem_customer_tracking" ("create_time"); -- source:mem_customer_tracking.SEL2
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_tracking_last_update_time" ON "StoreServerHaV2"."mem_customer_tracking" ("last_update_time"); -- source:mem_customer_tracking.SEL3
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_tracking_create_time_id" ON "StoreServerHaV2"."mem_customer_tracking" ("create_time", "id"); -- source:mem_customer_tracking.idx_create_time_id
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_mem_customer_tracking_uid_outbound_id" ON "StoreServerHaV2"."mem_customer_tracking" ("uid", "outbound_id"); -- query:WMS transformed outbound_id lookup
ANALYZE "StoreServerHaV2"."mem_customer_tracking";

-- hot_warehouse_outbound (source tables: 1)
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_hot_warehouse_outbound_uid" ON "StoreServerHaV2"."hot_warehouse_outbound" ("uid"); -- source:hot_warehouse_outbound.uid_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_hot_warehouse_outbound_last_update_time" ON "StoreServerHaV2"."hot_warehouse_outbound" ("last_update_time"); -- source:hot_warehouse_outbound.update_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_hot_warehouse_outbound_outbound_sn_create_time" ON "StoreServerHaV2"."hot_warehouse_outbound" ("outbound_sn", "create_time"); -- source:hot_warehouse_outbound.SELECT_KEY
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_hot_warehouse_outbound_uid_create_time" ON "StoreServerHaV2"."hot_warehouse_outbound" ("uid", "create_time"); -- query:WMS hot outbound tenant/date filter
ANALYZE "StoreServerHaV2"."hot_warehouse_outbound";

-- hot_warehouse_outbound_product (source tables: 1)
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_hot_warehouse_outbound_product_uid" ON "StoreServerHaV2"."hot_warehouse_outbound_product" ("uid"); -- source:hot_warehouse_outbound_product.uid_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_hot_warehouse_outbound_product_last_update_time" ON "StoreServerHaV2"."hot_warehouse_outbound_product" ("last_update_time"); -- source:hot_warehouse_outbound_product.update_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_hot_warehouse_outbound_product_uid_outbound_id_upc" ON "StoreServerHaV2"."hot_warehouse_outbound_product" ("uid", "outbound_id", "upc"); -- query:WMS hot outbound product join
ANALYZE "StoreServerHaV2"."hot_warehouse_outbound_product";

-- hot_warehouse_outbound_sn_record (source tables: 1)
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_hot_warehouse_outbound_sn_record_uid" ON "StoreServerHaV2"."hot_warehouse_outbound_sn_record" ("uid"); -- source:hot_warehouse_outbound_sn_record.uid_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_hot_warehouse_outbound_sn_record_last_update_time" ON "StoreServerHaV2"."hot_warehouse_outbound_sn_record" ("last_update_time"); -- source:hot_warehouse_outbound_sn_record.update_key
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_hot_warehouse_outbound_sn_record_uid_outbound_id" ON "StoreServerHaV2"."hot_warehouse_outbound_sn_record" ("uid", "outbound_id"); -- query:WMS hot serial-number join
ANALYZE "StoreServerHaV2"."hot_warehouse_outbound_sn_record";
