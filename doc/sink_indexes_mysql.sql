-- Generated from doc/db_structure.sql and config/mysql-shards-to-postgres18-wms.yaml.
-- Run after the CDC sink has created all target tables and completed the initial snapshot.
-- MySQL 8 / InnoDB. The helper makes reruns idempotent by generated index name.
-- Source UNIQUE indexes on merged shard targets are intentionally regular indexes.
-- Target tables: 34; indexes: 147.

USE `StoreServerHaV2`;

DELIMITER $$

DROP PROCEDURE IF EXISTS `_add_wms_sink_index_if_missing`$$
CREATE PROCEDURE `_add_wms_sink_index_if_missing`(
    IN p_table_name VARCHAR(64),
    IN p_index_name VARCHAR(64),
    IN p_unique BOOLEAN,
    IN p_columns VARCHAR(2048)
)
BEGIN
    DECLARE v_message VARCHAR(255);

    IF NOT EXISTS (
        SELECT 1
        FROM information_schema.tables
        WHERE table_schema = DATABASE()
          AND table_name = p_table_name
    ) THEN
        SET v_message = CONCAT('Missing sink table: ', DATABASE(), '.', p_table_name);
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = v_message;
    ELSEIF NOT EXISTS (
        SELECT 1
        FROM information_schema.statistics
        WHERE table_schema = DATABASE()
          AND table_name = p_table_name
          AND index_name = p_index_name
    ) THEN
        SET @wms_sink_index_ddl = CONCAT(
            'ALTER TABLE `', REPLACE(DATABASE(), '`', '``'), '`.`',
            REPLACE(p_table_name, '`', '``'), '` ADD ',
            IF(p_unique, 'UNIQUE ', ''),
            'INDEX `', REPLACE(p_index_name, '`', '``'), '` (', p_columns, '), ',
            'ALGORITHM=INPLACE, LOCK=NONE'
        );
        PREPARE wms_sink_index_stmt FROM @wms_sink_index_ddl;
        EXECUTE wms_sink_index_stmt;
        DEALLOCATE PREPARE wms_sink_index_stmt;
    END IF;
END$$

DELIMITER ;

-- mem_customer_amaz_order_m (source tables: 10)
-- NOTE: source UNIQUE semantics were removed because this target merges multiple source tables.
CALL `_add_wms_sink_index_if_missing`('mem_customer_amaz_order_m', 'idx_mem_customer_amaz_order_m_amaz_order_id_sid', FALSE, '`amaz_order_id`, `sid`'); -- source:mem_customer_amaz_order.UKEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_amaz_order_m', 'idx_mem_customer_amaz_order_m_uid', FALSE, '`uid`'); -- source:mem_customer_amaz_order.UID_KEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_amaz_order_m', 'idx_mem_customer_amaz_order_m_last_update_time', FALSE, '`last_update_time`'); -- source:mem_customer_amaz_order.UPDATE_KEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_amaz_order_m', 'idx_mem_customer_amaz_order_m_create_time', FALSE, '`create_time`'); -- source:mem_customer_amaz_order.create_time_key
CALL `_add_wms_sink_index_if_missing`('mem_customer_amaz_order_m', 'idx_mem_customer_amaz_order_m_uid_create_time', FALSE, '`uid`, `create_time`'); -- query:WMS order tenant/date filter
CALL `_add_wms_sink_index_if_missing`('mem_customer_amaz_order_m', 'idx_mem_customer_amaz_order_m_uid_amaz_order_id', FALSE, '`uid`, `amaz_order_id`'); -- query:WMS order/outbound correlation
ANALYZE TABLE `StoreServerHaV2`.`mem_customer_amaz_order_m`;

-- mem_customer_amaz_order_item_m (source tables: 10)
-- NOTE: source UNIQUE semantics were removed because this target merges multiple source tables.
CALL `_add_wms_sink_index_if_missing`('mem_customer_amaz_order_item_m', 'idx_mem_customer_amaz_order_item_m_amaz_order_id_sid_a_7d5421c4', FALSE, '`amaz_order_id`, `sid`, `asin`, `sku`, `order_item_id`, `quantity`'); -- source:mem_customer_amaz_order_item.UKEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_amaz_order_item_m', 'idx_mem_customer_amaz_order_item_m_last_update_time', FALSE, '`last_update_time`'); -- source:mem_customer_amaz_order_item.SEL_KEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_amaz_order_item_m', 'idx_mem_customer_amaz_order_item_m_create_time', FALSE, '`create_time`'); -- source:mem_customer_amaz_order_item.SEL_KEY2
CALL `_add_wms_sink_index_if_missing`('mem_customer_amaz_order_item_m', 'idx_mem_customer_amaz_order_item_m_uid', FALSE, '`uid`'); -- source:mem_customer_amaz_order_item.SEL_KEY3
CALL `_add_wms_sink_index_if_missing`('mem_customer_amaz_order_item_m', 'idx_mem_customer_amaz_order_item_m_uid_id', FALSE, '`uid`, `id`'); -- source:mem_customer_amaz_order_item.idx_uid_id
CALL `_add_wms_sink_index_if_missing`('mem_customer_amaz_order_item_m', 'idx_mem_customer_amaz_order_item_m_uid_sid_last_update_acac20f6', FALSE, '`uid`, `sid`, `last_update_time`, `sku`, `amaz_order_id`, `asin`'); -- source:mem_customer_amaz_order_item_2019.UID_KEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_amaz_order_item_m', 'idx_mem_customer_amaz_order_item_m_uid_amaz_order_id', FALSE, '`uid`, `amaz_order_id`'); -- query:WMS Amazon order-item join
ANALYZE TABLE `StoreServerHaV2`.`mem_customer_amaz_order_item_m`;

-- mem_customer_walmart_order_m (source tables: 10)
-- NOTE: source UNIQUE semantics were removed because this target merges multiple source tables.
CALL `_add_wms_sink_index_if_missing`('mem_customer_walmart_order_m', 'idx_mem_customer_walmart_order_m_purchase_order_id', FALSE, '`purchase_order_id`'); -- source:mem_customer_walmart_order.U_KEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_walmart_order_m', 'idx_mem_customer_walmart_order_m_create_time', FALSE, '`create_time`'); -- source:mem_customer_walmart_order.create_time_key
CALL `_add_wms_sink_index_if_missing`('mem_customer_walmart_order_m', 'idx_mem_customer_walmart_order_m_uid', FALSE, '`uid`'); -- source:mem_customer_walmart_order.S1
CALL `_add_wms_sink_index_if_missing`('mem_customer_walmart_order_m', 'idx_mem_customer_walmart_order_m_last_update_time', FALSE, '`last_update_time`'); -- source:mem_customer_walmart_order.S2
CALL `_add_wms_sink_index_if_missing`('mem_customer_walmart_order_m', 'idx_mem_customer_walmart_order_m_uid_last_update_time_b261dfd6', FALSE, '`uid`, `last_update_time`, `create_time`'); -- source:mem_customer_walmart_order_2019.SELECT_KEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_walmart_order_m', 'idx_mem_customer_walmart_order_m_uid_create_time', FALSE, '`uid`, `create_time`'); -- query:WMS Walmart tenant/date filter
CALL `_add_wms_sink_index_if_missing`('mem_customer_walmart_order_m', 'idx_mem_customer_walmart_order_m_uid_purchase_order_id', FALSE, '`uid`, `purchase_order_id`'); -- query:WMS Walmart/outbound correlation
ANALYZE TABLE `StoreServerHaV2`.`mem_customer_walmart_order_m`;

-- mem_customer_walmart_order_item_m (source tables: 10)
-- NOTE: source UNIQUE semantics were removed because this target merges multiple source tables.
CALL `_add_wms_sink_index_if_missing`('mem_customer_walmart_order_item_m', 'idx_mem_customer_walmart_order_item_m_purchase_order_i_38febece', FALSE, '`purchase_order_id`, `line_number`'); -- source:mem_customer_walmart_order_item.UKEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_walmart_order_item_m', 'idx_mem_customer_walmart_order_item_m_create_time', FALSE, '`create_time`'); -- source:mem_customer_walmart_order_item.create_time_key
CALL `_add_wms_sink_index_if_missing`('mem_customer_walmart_order_item_m', 'idx_mem_customer_walmart_order_item_m_uid', FALSE, '`uid`'); -- source:mem_customer_walmart_order_item.S1
CALL `_add_wms_sink_index_if_missing`('mem_customer_walmart_order_item_m', 'idx_mem_customer_walmart_order_item_m_last_update_time', FALSE, '`last_update_time`'); -- source:mem_customer_walmart_order_item.S2
CALL `_add_wms_sink_index_if_missing`('mem_customer_walmart_order_item_m', 'idx_mem_customer_walmart_order_item_m_uid_sid_last_upd_5614440a', FALSE, '`uid`, `sid`, `last_update_time`, `sku`, `purchase_order_id`, `wpid`, `create_time`'); -- source:mem_customer_walmart_order_item_2019.UID_KEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_walmart_order_item_m', 'idx_mem_customer_walmart_order_item_m_uid_purchase_order_id', FALSE, '`uid`, `purchase_order_id`'); -- query:WMS Walmart order-item join
ANALYZE TABLE `StoreServerHaV2`.`mem_customer_walmart_order_item_m`;

-- sys_warehouse_outbound_m (source tables: 17)
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_m', 'idx_sys_warehouse_outbound_m_uid', FALSE, '`uid`'); -- source:mem_supplier_warehouse_outbound.uid_key
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_m', 'idx_sys_warehouse_outbound_m_last_update_time_outbound_sn', FALSE, '`last_update_time`, `outbound_sn`'); -- source:mem_supplier_warehouse_outbound.update_key
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_m', 'idx_sys_warehouse_outbound_m_uid_outbound_id', FALSE, '`uid`, `outbound_id`'); -- source:mem_supplier_warehouse_outbound.idx_mem_supplier_warehouse_outbound_k1
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_m', 'idx_sys_warehouse_outbound_m_wh_id_create_time_outbound_id', FALSE, '`wh_id`, `create_time`, `outbound_id`'); -- source:mem_supplier_warehouse_outbound.idx_mem_supplier_warehouse_outbound_k2
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_m', 'idx_sys_warehouse_outbound_m_type_outbound_id', FALSE, '`type`, `outbound_id`'); -- source:mem_supplier_warehouse_outbound.idx_mem_supplier_warehouse_outbound_k3
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_m', 'idx_sys_warehouse_outbound_m_last_update_time', FALSE, '`last_update_time`'); -- source:sys_warehouse_outbound.update_key
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_m', 'idx_sys_warehouse_outbound_m_outbound_sn_create_time', FALSE, '`outbound_sn`, `create_time`'); -- source:sys_warehouse_outbound.SELECT_KEY
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_m', 'idx_sys_warehouse_outbound_m_outbound_sn', FALSE, '`outbound_sn`'); -- source:thd_warehouse_outbound.SELECT_KEY
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_m', 'idx_sys_warehouse_outbound_m_uid_amaz_order_id_type_state', FALSE, '`uid`, `amaz_order_id`, `type`, `state`'); -- query:WMS outbound existence/filter query
ANALYZE TABLE `StoreServerHaV2`.`sys_warehouse_outbound_m`;

-- sys_warehouse_outbound_tracking_m (source tables: 10)
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_tracking_m', 'idx_sys_warehouse_outbound_tracking_m_uid_outbound_id_7179bc9e', FALSE, '`uid`, `outbound_id`, `tracking_number`, `delete`'); -- source:mem_supplier_warehouse_outbound_tracking.idx_mem_supplier_warehouse_outbound_tracking_k1
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_tracking_m', 'idx_sys_warehouse_outbound_tracking_m_wh_id_last_updat_623a5026', FALSE, '`wh_id`, `last_update_time`, `outbound_id`, `tracking_number`, `delete`'); -- source:mem_supplier_warehouse_outbound_tracking.idx_mem_supplier_warehouse_outbound_tracking_k2
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_tracking_m', 'idx_sys_warehouse_outbound_tracking_m_last_update_time', FALSE, '`last_update_time`'); -- source:sys_warehouse_outbound_tracking.SELECT_KEY
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_tracking_m', 'idx_sys_warehouse_outbound_tracking_m_uid_last_update_e49355f5', FALSE, '`uid`, `last_update_time`, `outbound_id`, `tracking_number`, `delete`'); -- source:thd_warehouse_outbound_tracking.idx_thd_warehouse_outbound_tracking_k1
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_tracking_m', 'idx_sys_warehouse_outbound_tracking_m_uid_outbound_id', FALSE, '`uid`, `outbound_id`'); -- query:WMS outbound tracking join
ANALYZE TABLE `StoreServerHaV2`.`sys_warehouse_outbound_tracking_m`;

-- sys_warehouse_outbound_upload_file_record_m (source tables: 17)
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_upload_file_record_m', 'idx_sys_warehouse_outbound_upload_file_record_m_uid_id', FALSE, '`uid`, `id`'); -- source:mem_supplier_warehouse_outbound_upload_file_record.idx_mem_supplier_warehouse_outbound_upload_file_record_k1
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_upload_file_record_m', 'idx_sys_warehouse_outbound_upload_file_record_m_wh_id_3a1b84fb', FALSE, '`wh_id`, `last_update_time`, `id`'); -- source:mem_supplier_warehouse_outbound_upload_file_record.idx_mem_supplier_warehouse_outbound_upload_file_record_k2
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_upload_file_record_m', 'idx_sys_warehouse_outbound_upload_file_record_m_uid', FALSE, '`uid`'); -- source:sys_warehouse_outbound_upload_file_record.uid_key
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_upload_file_record_m', 'idx_sys_warehouse_outbound_upload_file_record_m_last_u_9917ea8c', FALSE, '`last_update_time`'); -- source:sys_warehouse_outbound_upload_file_record.update_key
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_upload_file_record_m', 'idx_sys_warehouse_outbound_upload_file_record_m_last_u_f3544854', FALSE, '`last_update_time`, `id`'); -- source:sys_warehouse_outbound_upload_file_record.idx_sys_warehouse_outbound_upload_file_record_k1
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_upload_file_record_m', 'idx_sys_warehouse_outbound_upload_file_record_m_uid_la_4b45a4b1', FALSE, '`uid`, `last_update_time`, `id`'); -- source:thd_warehouse_outbound_upload_file_record.idx_thd_warehouse_outbound_upload_file_record_k1
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_upload_file_record_m', 'idx_sys_warehouse_outbound_upload_file_record_m_uid_outbound_id', FALSE, '`uid`, `outbound_id`'); -- query:WMS upload-file join
ANALYZE TABLE `StoreServerHaV2`.`sys_warehouse_outbound_upload_file_record_m`;

-- sys_warehouse_outbound_product_m (source tables: 17)
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_product_m', 'idx_sys_warehouse_outbound_product_m_uid_outbound_id_upc', FALSE, '`uid`, `outbound_id`, `upc`'); -- source:mem_supplier_warehouse_outbound_product.idx_mem_supplier_warehouse_outbound_product_k1
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_product_m', 'idx_sys_warehouse_outbound_product_m_wh_id_last_update_32d6a3c1', FALSE, '`wh_id`, `last_update_time`, `outbound_id`, `upc`'); -- source:mem_supplier_warehouse_outbound_product.idx_mem_supplier_warehouse_outbound_product_k2
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_product_m', 'idx_sys_warehouse_outbound_product_m_uid', FALSE, '`uid`'); -- source:sys_warehouse_outbound_product.uid_key
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_product_m', 'idx_sys_warehouse_outbound_product_m_last_update_time', FALSE, '`last_update_time`'); -- source:sys_warehouse_outbound_product.update_key
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_product_m', 'idx_sys_warehouse_outbound_product_m_last_update_time_fa4e3750', FALSE, '`last_update_time`, `outbound_id`, `upc`'); -- source:sys_warehouse_outbound_product.idx_sys_warehouse_outbound_product_k1
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_product_m', 'idx_sys_warehouse_outbound_product_m_uid_last_update_t_567fd222', FALSE, '`uid`, `last_update_time`, `outbound_id`, `upc`'); -- source:thd_warehouse_outbound_product.idx_thd_warehouse_outbound_product_k1
ANALYZE TABLE `StoreServerHaV2`.`sys_warehouse_outbound_product_m`;

-- sys_warehouse_outbound_sn_record_m (source tables: 18)
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_sn_record_m', 'idx_sys_warehouse_outbound_sn_record_m_uid', FALSE, '`uid`'); -- source:mem_supplier_warehouse_outbound_sn_record.uid_key
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_sn_record_m', 'idx_sys_warehouse_outbound_sn_record_m_last_update_time', FALSE, '`last_update_time`'); -- source:mem_supplier_warehouse_outbound_sn_record.update_key
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_sn_record_m', 'idx_sys_warehouse_outbound_sn_record_m_uid_id', FALSE, '`uid`, `id`'); -- source:mem_supplier_warehouse_outbound_sn_record.idx_mem_supplier_warehouse_outbound_sn_record_k1
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_sn_record_m', 'idx_sys_warehouse_outbound_sn_record_m_wh_id_id', FALSE, '`wh_id`, `id`'); -- source:mem_supplier_warehouse_outbound_sn_record.idx_mem_supplier_warehouse_outbound_sn_record_k2
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_sn_record_m', 'idx_sys_warehouse_outbound_sn_record_m_last_update_time_id', FALSE, '`last_update_time`, `id`'); -- source:sys_warehouse_outbound_sn_record.idx_sys_warehouse_outbound_sn_record_k1
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_sn_record_m', 'idx_sys_warehouse_outbound_sn_record_m_uid_last_update_time_id', FALSE, '`uid`, `last_update_time`, `id`'); -- source:thd_warehouse_outbound_sn_record.idx_thd_warehouse_outbound_sn_record_k1
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_sn_record_m', 'idx_sys_warehouse_outbound_sn_record_m_uid_outbound_id', FALSE, '`uid`, `outbound_id`'); -- query:WMS serial-number join
ANALYZE TABLE `StoreServerHaV2`.`sys_warehouse_outbound_sn_record_m`;

-- sys_warehouse_outbound_product_bo_sn_m (source tables: 9)
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_product_bo_sn_m', 'idx_sys_warehouse_outbound_product_bo_sn_m_uid', FALSE, '`uid`'); -- source:sys_warehouse_outbound_product_bo_sn.uid_key
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_product_bo_sn_m', 'idx_sys_warehouse_outbound_product_bo_sn_m_last_update_time', FALSE, '`last_update_time`'); -- source:sys_warehouse_outbound_product_bo_sn.update_key
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_product_bo_sn_m', 'idx_sys_warehouse_outbound_product_bo_sn_m_last_update_e73fcefe', FALSE, '`last_update_time`, `outbound_id`, `upc`, `bo_sn`'); -- source:sys_warehouse_outbound_product_bo_sn.idx_sys_warehouse_outbound_product_bo_sn_k1
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_product_bo_sn_m', 'idx_sys_warehouse_outbound_product_bo_sn_m_uid_last_up_de867a79', FALSE, '`uid`, `last_update_time`, `outbound_id`, `upc`, `bo_sn`'); -- source:thd_warehouse_outbound_product_bo_sn.idx_thd_warehouse_outbound_product_bo_sn_k1
CALL `_add_wms_sink_index_if_missing`('sys_warehouse_outbound_product_bo_sn_m', 'idx_sys_warehouse_outbound_product_bo_sn_m_uid_outboun_0d57dd97', FALSE, '`uid`, `outbound_id`, `upc`, `delete`'); -- query:WMS BO serial-number join
ANALYZE TABLE `StoreServerHaV2`.`sys_warehouse_outbound_product_bo_sn_m`;

-- mem_customer_amaz_order_item_gift (source tables: 1)
CALL `_add_wms_sink_index_if_missing`('mem_customer_amaz_order_item_gift', 'idx_mem_customer_amaz_order_item_gift_uid', FALSE, '`uid`'); -- source:mem_customer_amaz_order_item_gift.uid_key
CALL `_add_wms_sink_index_if_missing`('mem_customer_amaz_order_item_gift', 'idx_mem_customer_amaz_order_item_gift_last_update_time', FALSE, '`last_update_time`'); -- source:mem_customer_amaz_order_item_gift.update_key
CALL `_add_wms_sink_index_if_missing`('mem_customer_amaz_order_item_gift', 'idx_mem_customer_amaz_order_item_gift_uid_last_update_time', FALSE, '`uid`, `last_update_time`'); -- source:mem_customer_amaz_order_item_gift.idx_uid_last_update
CALL `_add_wms_sink_index_if_missing`('mem_customer_amaz_order_item_gift', 'idx_mem_customer_amaz_order_item_gift_uid_last_update_5b3dbd42', FALSE, '`uid`, `last_update_time`, `id`, `upc`'); -- source:mem_customer_amaz_order_item_gift.idx_mem_customer_amaz_order_item_gift_k1
CALL `_add_wms_sink_index_if_missing`('mem_customer_amaz_order_item_gift', 'idx_mem_customer_amaz_order_item_gift_uid_id', FALSE, '`uid`, `id`'); -- query:WMS Amazon gift join
ANALYZE TABLE `StoreServerHaV2`.`mem_customer_amaz_order_item_gift`;

-- mem_customer_amaz_shop (source tables: 1)
CALL `_add_wms_sink_index_if_missing`('mem_customer_amaz_shop', 'uq_mem_customer_amaz_shop_seller_id', TRUE, '`seller_id`'); -- source:mem_customer_amaz_shop.U_KEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_amaz_shop', 'idx_mem_customer_amaz_shop_uid_sid', FALSE, '`uid`, `sid`'); -- query:WMS Amazon shop join
ANALYZE TABLE `StoreServerHaV2`.`mem_customer_amaz_shop`;

-- mem_customer_amaz_order_tracking (source tables: 1)
CALL `_add_wms_sink_index_if_missing`('mem_customer_amaz_order_tracking', 'idx_mem_customer_amaz_order_tracking_amaz_order_id', FALSE, '`amaz_order_id`'); -- source:mem_customer_amaz_order_tracking.SEL1
CALL `_add_wms_sink_index_if_missing`('mem_customer_amaz_order_tracking', 'idx_mem_customer_amaz_order_tracking_uid', FALSE, '`uid`'); -- source:mem_customer_amaz_order_tracking.SEL2
CALL `_add_wms_sink_index_if_missing`('mem_customer_amaz_order_tracking', 'idx_mem_customer_amaz_order_tracking_tracking_number', FALSE, '`tracking_number`'); -- source:mem_customer_amaz_order_tracking.SEL3
CALL `_add_wms_sink_index_if_missing`('mem_customer_amaz_order_tracking', 'idx_mem_customer_amaz_order_tracking_uid_amaz_order_id', FALSE, '`uid`, `amaz_order_id`'); -- query:WMS order tracking join
ANALYZE TABLE `StoreServerHaV2`.`mem_customer_amaz_order_tracking`;

-- mem_customer_walmart_order_item_gift (source tables: 1)
CALL `_add_wms_sink_index_if_missing`('mem_customer_walmart_order_item_gift', 'idx_mem_customer_walmart_order_item_gift_uid', FALSE, '`uid`'); -- source:mem_customer_walmart_order_item_gift.uid_key
CALL `_add_wms_sink_index_if_missing`('mem_customer_walmart_order_item_gift', 'idx_mem_customer_walmart_order_item_gift_last_update_time', FALSE, '`last_update_time`'); -- source:mem_customer_walmart_order_item_gift.update_key
CALL `_add_wms_sink_index_if_missing`('mem_customer_walmart_order_item_gift', 'idx_mem_customer_walmart_order_item_gift_uid_last_upda_da128b17', FALSE, '`uid`, `last_update_time`, `id`, `upc`'); -- source:mem_customer_walmart_order_item_gift.idx_mem_customer_walmart_order_item_gift_k1
CALL `_add_wms_sink_index_if_missing`('mem_customer_walmart_order_item_gift', 'idx_mem_customer_walmart_order_item_gift_uid_id', FALSE, '`uid`, `id`'); -- query:WMS Walmart gift join
ANALYZE TABLE `StoreServerHaV2`.`mem_customer_walmart_order_item_gift`;

-- mem_customer_walmart_shop (source tables: 1)
CALL `_add_wms_sink_index_if_missing`('mem_customer_walmart_shop', 'uq_mem_customer_walmart_shop_client_id', TRUE, '`client_id`'); -- source:mem_customer_walmart_shop.U_KEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_walmart_shop', 'idx_mem_customer_walmart_shop_uid_closed_order_event_state', FALSE, '`uid`, `closed`, `order_event_state`'); -- source:mem_customer_walmart_shop.SELECT_KEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_walmart_shop', 'idx_mem_customer_walmart_shop_uid_sid', FALSE, '`uid`, `sid`'); -- query:WMS Walmart shop join
ANALYZE TABLE `StoreServerHaV2`.`mem_customer_walmart_shop`;

-- mem_customer_ship_station_order (source tables: 1)
CALL `_add_wms_sink_index_if_missing`('mem_customer_ship_station_order', 'uq_mem_customer_ship_station_order_order_id', TRUE, '`order_id`'); -- source:mem_customer_ship_station_order.U_KEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_ship_station_order', 'idx_mem_customer_ship_station_order_create_time', FALSE, '`create_time`'); -- source:mem_customer_ship_station_order.create_time_key
CALL `_add_wms_sink_index_if_missing`('mem_customer_ship_station_order', 'idx_mem_customer_ship_station_order_last_update_time', FALSE, '`last_update_time`'); -- source:mem_customer_ship_station_order.SELECT_KEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_ship_station_order', 'idx_mem_customer_ship_station_order_uid_create_time', FALSE, '`uid`, `create_time`'); -- query:WMS ShipStation tenant/date filter
CALL `_add_wms_sink_index_if_missing`('mem_customer_ship_station_order', 'idx_mem_customer_ship_station_order_uid_order_no', FALSE, '`uid`, `order_no`'); -- query:WMS ShipStation/outbound correlation
ANALYZE TABLE `StoreServerHaV2`.`mem_customer_ship_station_order`;

-- mem_customer_ship_station_order_item (source tables: 1)
CALL `_add_wms_sink_index_if_missing`('mem_customer_ship_station_order_item', 'uq_mem_customer_ship_station_order_item_order_id_order_item_id', TRUE, '`order_id`, `order_item_id`'); -- source:mem_customer_ship_station_order_item.UKEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_ship_station_order_item', 'idx_mem_customer_ship_station_order_item_create_time', FALSE, '`create_time`'); -- source:mem_customer_ship_station_order_item.create_time_key
CALL `_add_wms_sink_index_if_missing`('mem_customer_ship_station_order_item', 'idx_mem_customer_ship_station_order_item_last_update_time', FALSE, '`last_update_time`'); -- source:mem_customer_ship_station_order_item.UID_KEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_ship_station_order_item', 'idx_mem_customer_ship_station_order_item_uid_order_id', FALSE, '`uid`, `order_id`'); -- query:WMS ShipStation order-item join
ANALYZE TABLE `StoreServerHaV2`.`mem_customer_ship_station_order_item`;

-- mem_customer_ship_station_order_item_gift (source tables: 1)
CALL `_add_wms_sink_index_if_missing`('mem_customer_ship_station_order_item_gift', 'idx_mem_customer_ship_station_order_item_gift_uid', FALSE, '`uid`'); -- source:mem_customer_ship_station_order_item_gift.uid_key
CALL `_add_wms_sink_index_if_missing`('mem_customer_ship_station_order_item_gift', 'idx_mem_customer_ship_station_order_item_gift_last_update_time', FALSE, '`last_update_time`'); -- source:mem_customer_ship_station_order_item_gift.update_key
CALL `_add_wms_sink_index_if_missing`('mem_customer_ship_station_order_item_gift', 'idx_mem_customer_ship_station_order_item_gift_uid_id', FALSE, '`uid`, `id`'); -- query:WMS ShipStation gift join
ANALYZE TABLE `StoreServerHaV2`.`mem_customer_ship_station_order_item_gift`;

-- mem_customer_ship_station_shop (source tables: 1)
CALL `_add_wms_sink_index_if_missing`('mem_customer_ship_station_shop', 'idx_mem_customer_ship_station_shop_uid', FALSE, '`uid`'); -- source:mem_customer_ship_station_shop.SELECT_KEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_ship_station_shop', 'idx_mem_customer_ship_station_shop_uid_sid', FALSE, '`uid`, `sid`'); -- query:WMS ShipStation shop join
ANALYZE TABLE `StoreServerHaV2`.`mem_customer_ship_station_shop`;

-- mem_customer_best_buy_order (source tables: 1)
CALL `_add_wms_sink_index_if_missing`('mem_customer_best_buy_order', 'uq_mem_customer_best_buy_order_order_id', TRUE, '`order_id`'); -- source:mem_customer_best_buy_order.U_KEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_best_buy_order', 'idx_mem_customer_best_buy_order_create_time', FALSE, '`create_time`'); -- source:mem_customer_best_buy_order.create_time_key
CALL `_add_wms_sink_index_if_missing`('mem_customer_best_buy_order', 'idx_mem_customer_best_buy_order_last_update_time', FALSE, '`last_update_time`'); -- source:mem_customer_best_buy_order.SELECT_KEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_best_buy_order', 'idx_mem_customer_best_buy_order_uid_create_time', FALSE, '`uid`, `create_time`'); -- query:WMS BestBuy tenant/date filter
CALL `_add_wms_sink_index_if_missing`('mem_customer_best_buy_order', 'idx_mem_customer_best_buy_order_uid_order_no', FALSE, '`uid`, `order_no`'); -- query:WMS BestBuy/outbound correlation
ANALYZE TABLE `StoreServerHaV2`.`mem_customer_best_buy_order`;

-- mem_customer_best_buy_order_item (source tables: 1)
CALL `_add_wms_sink_index_if_missing`('mem_customer_best_buy_order_item', 'uq_mem_customer_best_buy_order_item_order_id_order_item_id', TRUE, '`order_id`, `order_item_id`'); -- source:mem_customer_best_buy_order_item.UKEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_best_buy_order_item', 'idx_mem_customer_best_buy_order_item_create_time', FALSE, '`create_time`'); -- source:mem_customer_best_buy_order_item.create_time_key
CALL `_add_wms_sink_index_if_missing`('mem_customer_best_buy_order_item', 'idx_mem_customer_best_buy_order_item_last_update_time', FALSE, '`last_update_time`'); -- source:mem_customer_best_buy_order_item.UID_KEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_best_buy_order_item', 'idx_mem_customer_best_buy_order_item_uid_order_id', FALSE, '`uid`, `order_id`'); -- query:WMS BestBuy order-item join
ANALYZE TABLE `StoreServerHaV2`.`mem_customer_best_buy_order_item`;

-- mem_customer_best_buy_order_item_gift (source tables: 1)
CALL `_add_wms_sink_index_if_missing`('mem_customer_best_buy_order_item_gift', 'idx_mem_customer_best_buy_order_item_gift_uid', FALSE, '`uid`'); -- source:mem_customer_best_buy_order_item_gift.uid_key
CALL `_add_wms_sink_index_if_missing`('mem_customer_best_buy_order_item_gift', 'idx_mem_customer_best_buy_order_item_gift_last_update_time', FALSE, '`last_update_time`'); -- source:mem_customer_best_buy_order_item_gift.update_key
CALL `_add_wms_sink_index_if_missing`('mem_customer_best_buy_order_item_gift', 'idx_mem_customer_best_buy_order_item_gift_uid_id', FALSE, '`uid`, `id`'); -- query:WMS BestBuy gift join
ANALYZE TABLE `StoreServerHaV2`.`mem_customer_best_buy_order_item_gift`;

-- mem_customer_best_buy_shop (source tables: 1)
CALL `_add_wms_sink_index_if_missing`('mem_customer_best_buy_shop', 'idx_mem_customer_best_buy_shop_uid', FALSE, '`uid`'); -- source:mem_customer_best_buy_shop.SELECT_KEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_best_buy_shop', 'idx_mem_customer_best_buy_shop_uid_sid', FALSE, '`uid`, `sid`'); -- query:WMS BestBuy shop join
ANALYZE TABLE `StoreServerHaV2`.`mem_customer_best_buy_shop`;

-- mem_customer_market_order_address_info (source tables: 1)
CALL `_add_wms_sink_index_if_missing`('mem_customer_market_order_address_info', 'idx_mem_customer_market_order_address_info_order_id', FALSE, '`order_id`'); -- source:mem_customer_market_order_address_info.o_idx
CALL `_add_wms_sink_index_if_missing`('mem_customer_market_order_address_info', 'idx_mem_customer_market_order_address_info_order_no', FALSE, '`order_no`'); -- source:mem_customer_market_order_address_info.o_idx2
CALL `_add_wms_sink_index_if_missing`('mem_customer_market_order_address_info', 'idx_mem_customer_market_order_address_info_create_time', FALSE, '`create_time`'); -- source:mem_customer_market_order_address_info.o_idx3
ANALYZE TABLE `StoreServerHaV2`.`mem_customer_market_order_address_info`;

-- mem_customer_market_order_item (source tables: 1)
CALL `_add_wms_sink_index_if_missing`('mem_customer_market_order_item', 'uq_mem_customer_market_order_item_order_id_order_item_id', TRUE, '`order_id`, `order_item_id`'); -- source:mem_customer_market_order_item.UKEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_market_order_item', 'idx_mem_customer_market_order_item_create_time', FALSE, '`create_time`'); -- source:mem_customer_market_order_item.create_time_key
CALL `_add_wms_sink_index_if_missing`('mem_customer_market_order_item', 'idx_mem_customer_market_order_item_last_update_time', FALSE, '`last_update_time`'); -- source:mem_customer_market_order_item.UID_KEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_market_order_item', 'idx_mem_customer_market_order_item_order_no', FALSE, '`order_no`'); -- source:mem_customer_market_order_item.SEL_KEY
ANALYZE TABLE `StoreServerHaV2`.`mem_customer_market_order_item`;

-- mem_customer_data (source tables: 1)
ANALYZE TABLE `StoreServerHaV2`.`mem_customer_data`;

-- mem_customer_product (source tables: 1)
CALL `_add_wms_sink_index_if_missing`('mem_customer_product', 'uq_mem_customer_product_upc_uid', TRUE, '`upc`, `uid`'); -- source:mem_customer_product.u_key
CALL `_add_wms_sink_index_if_missing`('mem_customer_product', 'idx_mem_customer_product_uid_last_update_time', FALSE, '`uid`, `last_update_time`'); -- source:mem_customer_product.s_key
CALL `_add_wms_sink_index_if_missing`('mem_customer_product', 'idx_mem_customer_product_active', FALSE, '`active`'); -- source:mem_customer_product.SEL_KEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_product', 'idx_mem_customer_product_uid_id', FALSE, '`uid`, `id`'); -- source:mem_customer_product.idx_uid_id
ANALYZE TABLE `StoreServerHaV2`.`mem_customer_product`;

-- mem_customer_product_upc_code (source tables: 1)
CALL `_add_wms_sink_index_if_missing`('mem_customer_product_upc_code', 'uq_mem_customer_product_upc_code_upc_code_uid', TRUE, '`upc_code`, `uid`'); -- source:mem_customer_product_upc_code.U_KEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_product_upc_code', 'idx_mem_customer_product_upc_code_uid', FALSE, '`uid`'); -- source:mem_customer_product_upc_code.uid_KEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_product_upc_code', 'idx_mem_customer_product_upc_code_last_update_time', FALSE, '`last_update_time`'); -- source:mem_customer_product_upc_code.last_update_time_key
CALL `_add_wms_sink_index_if_missing`('mem_customer_product_upc_code', 'idx_mem_customer_product_upc_code_uid_id', FALSE, '`uid`, `id`'); -- source:mem_customer_product_upc_code.idx_uid_id
ANALYZE TABLE `StoreServerHaV2`.`mem_customer_product_upc_code`;

-- sys_product (source tables: 1)
CALL `_add_wms_sink_index_if_missing`('sys_product', 'uq_sys_product_upc', TRUE, '`upc`'); -- source:sys_product.u_key
CALL `_add_wms_sink_index_if_missing`('sys_product', 'idx_sys_product_upc_update_inbound_last_update_time', FALSE, '`upc`, `update_inbound`, `last_update_time`'); -- source:sys_product.SELECT_KEY
CALL `_add_wms_sink_index_if_missing`('sys_product', 'idx_sys_product_last_update_time', FALSE, '`last_update_time`'); -- source:sys_product.SEL_KEY
CALL `_add_wms_sink_index_if_missing`('sys_product', 'idx_sys_product_active', FALSE, '`active`'); -- source:sys_product.SEL_KEY2
ANALYZE TABLE `StoreServerHaV2`.`sys_product`;

-- mem_ups_capital (source tables: 1)
CALL `_add_wms_sink_index_if_missing`('mem_ups_capital', 'idx_mem_ups_capital_uid_outbound_id', FALSE, '`uid`, `outbound_id`'); -- query:WMS UPS Capital join
ANALYZE TABLE `StoreServerHaV2`.`mem_ups_capital`;

-- mem_customer_tracking (source tables: 1)
CALL `_add_wms_sink_index_if_missing`('mem_customer_tracking', 'idx_mem_customer_tracking_tracking_number_last_update_911e92f9', FALSE, '`tracking_number`, `last_update_time`, `uid`, `create_time`'); -- source:mem_customer_tracking.SELECT_KEY
CALL `_add_wms_sink_index_if_missing`('mem_customer_tracking', 'idx_mem_customer_tracking_uid', FALSE, '`uid`'); -- source:mem_customer_tracking.SEL1
CALL `_add_wms_sink_index_if_missing`('mem_customer_tracking', 'idx_mem_customer_tracking_create_time', FALSE, '`create_time`'); -- source:mem_customer_tracking.SEL2
CALL `_add_wms_sink_index_if_missing`('mem_customer_tracking', 'idx_mem_customer_tracking_last_update_time', FALSE, '`last_update_time`'); -- source:mem_customer_tracking.SEL3
CALL `_add_wms_sink_index_if_missing`('mem_customer_tracking', 'idx_mem_customer_tracking_create_time_id', FALSE, '`create_time`, `id`'); -- source:mem_customer_tracking.idx_create_time_id
CALL `_add_wms_sink_index_if_missing`('mem_customer_tracking', 'idx_mem_customer_tracking_uid_outbound_id', FALSE, '`uid`, `outbound_id`'); -- query:WMS transformed outbound_id lookup
ANALYZE TABLE `StoreServerHaV2`.`mem_customer_tracking`;

-- hot_warehouse_outbound (source tables: 1)
CALL `_add_wms_sink_index_if_missing`('hot_warehouse_outbound', 'idx_hot_warehouse_outbound_uid', FALSE, '`uid`'); -- source:hot_warehouse_outbound.uid_key
CALL `_add_wms_sink_index_if_missing`('hot_warehouse_outbound', 'idx_hot_warehouse_outbound_last_update_time', FALSE, '`last_update_time`'); -- source:hot_warehouse_outbound.update_key
CALL `_add_wms_sink_index_if_missing`('hot_warehouse_outbound', 'idx_hot_warehouse_outbound_outbound_sn_create_time', FALSE, '`outbound_sn`, `create_time`'); -- source:hot_warehouse_outbound.SELECT_KEY
CALL `_add_wms_sink_index_if_missing`('hot_warehouse_outbound', 'idx_hot_warehouse_outbound_uid_create_time', FALSE, '`uid`, `create_time`'); -- query:WMS hot outbound tenant/date filter
ANALYZE TABLE `StoreServerHaV2`.`hot_warehouse_outbound`;

-- hot_warehouse_outbound_product (source tables: 1)
CALL `_add_wms_sink_index_if_missing`('hot_warehouse_outbound_product', 'idx_hot_warehouse_outbound_product_uid', FALSE, '`uid`'); -- source:hot_warehouse_outbound_product.uid_key
CALL `_add_wms_sink_index_if_missing`('hot_warehouse_outbound_product', 'idx_hot_warehouse_outbound_product_last_update_time', FALSE, '`last_update_time`'); -- source:hot_warehouse_outbound_product.update_key
CALL `_add_wms_sink_index_if_missing`('hot_warehouse_outbound_product', 'idx_hot_warehouse_outbound_product_uid_outbound_id_upc', FALSE, '`uid`, `outbound_id`, `upc`'); -- query:WMS hot outbound product join
ANALYZE TABLE `StoreServerHaV2`.`hot_warehouse_outbound_product`;

-- hot_warehouse_outbound_sn_record (source tables: 1)
CALL `_add_wms_sink_index_if_missing`('hot_warehouse_outbound_sn_record', 'idx_hot_warehouse_outbound_sn_record_uid', FALSE, '`uid`'); -- source:hot_warehouse_outbound_sn_record.uid_key
CALL `_add_wms_sink_index_if_missing`('hot_warehouse_outbound_sn_record', 'idx_hot_warehouse_outbound_sn_record_last_update_time', FALSE, '`last_update_time`'); -- source:hot_warehouse_outbound_sn_record.update_key
CALL `_add_wms_sink_index_if_missing`('hot_warehouse_outbound_sn_record', 'idx_hot_warehouse_outbound_sn_record_uid_outbound_id', FALSE, '`uid`, `outbound_id`'); -- query:WMS hot serial-number join
ANALYZE TABLE `StoreServerHaV2`.`hot_warehouse_outbound_sn_record`;

DROP PROCEDURE IF EXISTS `_add_wms_sink_index_if_missing`;
