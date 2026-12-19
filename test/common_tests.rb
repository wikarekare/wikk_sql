module CommonTests
  TABLE_T1 = [
    { 'id' => 1, 's' => 'test1.1', 'n' => 9 },
    { 'id' => 2, 's' => 'test1.2', 'n' => 8 },
    { 'id' => 3, 's' => 'test1.3', 'n' => 7 },
    { 'id' => 4, 's' => 'test1.4', 'n' => 6 }
  ]
  TABLE_T2 = [
    { 'id' => 1, 's' => 'test2.1' },
    { 'id' => 2, 's' => 'test2.2' },
    { 'id' => 3, 's' => 'test2.3' },
    { 'id' => 4, 's' => 'test2.4' }
  ]

  def test_adaptor
    WIKK::SQL.connect(@config) do |my|
      assert_equal @config.adaptor, my.adaptor
    end
  end

  def test_connected
    WIKK::SQL.connect(@config) do |my|
      assert my.connected?
    end
  end

  def test_class_lvl_each_row
    r = 0
    WIKK::SQL.each_row(@config, 'SELECT id, s FROM T1 ORDER BY id') do |row|
      assert_equal TABLE_T1[r]['id'], row[0]
      assert_equal TABLE_T1[r]['s'], row[1]
      r += 1
    end
  end

  def test_class_lvl_each_hash
    r = 0
    WIKK::SQL.each_hash(@config, 'SELECT * FROM T1 ORDER BY id') do |row|
      assert_equal TABLE_T1[r], row
      r += 1
    end
  end

  def test_class_lvl_each_sym
    r = 0
    WIKK::SQL.each_sym(@config, 'SELECT * FROM T1 ORDER BY id') do |row|
      h_sym = TABLE_T1[r].transform_keys(&:to_sym)
      assert_equal h_sym, row
      r += 1
    end
  end

  def test_instance_lvl_each_row
    r = 0
    WIKK::SQL.connect(@config) do |sql|
      sql.each_row('SELECT id, s FROM T1 ORDER BY id') do |row|
        assert_equal TABLE_T1[r]['id'], row[0]
        assert_equal TABLE_T1[r]['s'], row[1]
        r += 1
      end
      assert_equal 4, sql.affected_rows
    end
  end

  def test_instance_lvl_each_hash
    r = 0
    WIKK::SQL.connect(@config) do |sql|
      sql.each_hash('SELECT * FROM T1 ORDER BY id') do |row|
        assert_equal TABLE_T1[r], row
        r += 1
      end
      assert_equal 4, sql.affected_rows
    end
  end

  def test_transaction
    WIKK::SQL.connect(@config) do |sql|
      sql.transaction do
        r = 0
        sql.each_row('SELECT id, s, n FROM T1 ORDER BY id') do |row|
          assert_equal TABLE_T1[r].values, row
          r += 1
        end
        r = 0
        sql.each_row('SELECT id, s FROM T2 ORDER BY id') do |row|
          assert_equal TABLE_T2[r].values, row
          r += 1
        end
      end
    end
  end
end
