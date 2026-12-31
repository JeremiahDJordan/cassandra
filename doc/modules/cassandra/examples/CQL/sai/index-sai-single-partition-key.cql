CREATE INDEX ON demo2.person_id_name_primarykey (id)
  USING 'sai';

SELECT * FROM demo2.person_id_name_primarykey WHERE id > 100;