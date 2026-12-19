# Provides common front end, even if we change the connector library
# Choice of ruby-mysql or mysql2 connectors
module WIKK
  require 'pp'
  require 'json'

  # From mysql.h, but mostly blank for both our connectors
  MySQL_FIELD = Struct.new(
    :name,        # Field name. Could be an 'as' alias
    :org_name,    # Field name, not aliased (for introspection)
    :table,       # Table name. Could be an 'as' alias
    :org_table,   # Table name, not aliased (for introspection)
    :db,          # database for table (useful for multitable queries)
    :catalog,     # catalog for table
    :def,         # Default value (if code wants to revert to the default)
    :col_width,   # Width of column (length in mysql.h, but length is taken in Ruby)
    :max_length,  # Max width for selected set
    :flags,       # Div flags
    :decimals,    # Number of decimals in field
    :charsetnr,   # Character set
    :type,        # Field type
    :extension
  )

  # WIKK_SQL wrapper for ruby trilogy, mysql2 and ruby-mysql gems.
  # @attr_reader [Numeric] affected_rows the number of rows changed, deleted, or added.
  # @attr_reader [Mysql::Result] result the last query's result (from Adpator)
  # @attr_reader [Mysql] my the DB connection descriptor
  class SQL
    VERSION = '0.3.0'
    MYSQL_ESCAPE_MAP = {
      "\x00" => '\\0',
      "\n"   => '\\n',
      "\r"   => '\\r',
      '\\'   => '\\\\',
      "'"    => "\\'",
      '"'    => '\\"',
      "\x1a" => '\\Z'
    }.freeze

    attr_reader :affected_rows # Both result.count or result.affected_rows (Depending an query)
    attr_reader :result        # Result from Trilogy
    attr_reader :my            # Trilogy instance
    attr_accessor :encoding    # String encoding. We are assuming this is always
    attr_reader :adaptor       # How we are accessing the DB

    # Set globals. Use.connect or .open, rather than .new
    def initialize(db_config = nil)
      @encoding = Encoding::UTF_8

      if !db_config.nil? && db_config.respond_to?(:adaptor) && !db_config.adaptor.nil?
        if [ 'trilogy', 'mysql2', 'ruby-mysql' ].include?(db_config.adaptor)
          @adaptor = db_config.adaptor
          require_relative "wikk_sql/wikk_#{db_config.adaptor}"
          return
        else # An unknown connector
          raise 'Need trilogy, mysql2 or ruby-mysql gems'
        end
      end

      # Try trilogy, mysql2 then (ruby) mysql
      [ 'trilogy', 'mysql2', 'ruby-mysql' ].each do |adaptor|
        begin
          Gem::Specification.find_by_name(adaptor)
        rescue Gem::MissingSpecError
          # Ignore
        else
          # Trilogy present.
          # Also suffers from not revealing table names
          @adaptor = adaptor
          require_relative "wikk_sql/wikk_#{adaptor}"
          return
        end
      end
      raise Gem::MissingSpecError 'Need trilogy, mysql2 or ruby-mysql gems'
    end

    # Create WIKK::SQL instance and set up the mySQL connection.
    # @param db_config [Configuration]  Configuration class, Hash, or any class with appropriate attr_readers.
    # @yieldparam sql [WIKK_SQL] if a block is given.
    # @return [NilClass] if block is given, and closes the mySQL connection.
    # @return [WIKK_SQL] if no block is given, and caller must call sql.close
    def self.connect(db_config)
      sql = self.new(db_config) # Create an instance of WIKK::SQL
      sql.connect(db_config)  # Connect to the database
      if block_given?
        yield sql             # Yield the instance, so caller can access methods
        return sql.close      # Clean up at end of the callers block
      else
        return sql            # Return new instance of WIKK::SQL
      end
    end

    # Probably best to not do what I'm about to do. Better to use built in #escape
    # Assuming we are only escaping strings that we are going to inject into a query.
    # @param query_str [String]
    # @return [String] escaped problematic chars in query_str
    def self.escape(query_str)
      str = String.try_convert(query_str) or raise TypeError, "no implicit conversion of #{query_str.class} into String"
      if @encoding != str.encoding && !(str.ascii_only? && str.encoding.ascii_compatible?) && str.encoding != ::Encoding::ASCII_8BIT
        str = str.encode(@encoding)
        raise ArgumentError, 'Invalid UTF-8 string' unless str.valid_encoding?
      end
      str.gsub(/[\x00\n\r\\'"\x1a]/, MYSQL_ESCAPE_MAP)
    end

    # Create WIKK::SQL instance and set up the mySQL connection, and Run a query on the DB server.
    #
    # @param db_config [Configuration]  Configuration class, Hash, or any class with appropriate attr_readers.
    # @param the_query [String]  Sql query to send to DB server.
    # @raise [Trilogy] passes on Trilogy errors, freeing the result.
    # @yieldparam [Mysql::Result] @result and @affected_rows are also set.
    # @return [Mysql::Result] @result and @affected_rows are also set.
    def self.query(db_config, the_query)
      self.connect( db_config ) do |sql|
        result = sql.query(the_query)
        if block_given?
          yield result
          return sql.affected_rows
        else
          return result
        end
      end
    end

    # Create WIKK::SQL instance and set up the mySQL connection, and Run a query on the DB server.
    # Yields query query results row by row, as Array
    #
    # @param db_config [Configuration]  Configuration class, Hash, or any class with appropriate attr_readers.
    # @param query [String]  Sql query to send to DB server.
    # @raise [Trilogy] passes on Trilogy errors, freeing the result.
    # @yieldparam [Array] each result row
    # @note @result and @affected_rows are also set via call to query().
    def self.each_row(db_config, query, &block)
      self.connect( db_config ) do |sql|
        if block_given?
          sql.each_row(query, &block)
          return sql.affected_rows
        else
          return sql.each_row(query)
        end
      end
    end

    # Create WIKK::SQL instance and set up the mySQL connection, and Run a query on the DB server.
    # Yields query result row by row, as Hash, using String keys
    #
    # @param db_config [Configuration]  Configuration class, Hash, or any class with appropriate attr_readers.
    # @param query [String]  Sql query to send to DB server.
    # @param with_table_names [Boolean] if TrueClass, then table names are included in the hash keys.
    # @raise [Trilogy] passes on Trilogy errors, freeing the result.
    # @yieldparam [Hash] each result row
    # @note @result and @affected_rows are also set via call to query().
    def self.each_hash(db_config, query, with_table_names = false, &block)
      self.connect( db_config ) do |sql|
        if block_given?
          sql.each_hash(query, with_table_names, &block)
          return sql.affected_rows
        else
          return sql.each_hash(query, with_table_names)
        end
      end
    end

    # Create WIKK::SQL instance and set up the mySQL connection, and Run a query on the DB server.
    # Yields query result row by row, as Hash using Symbol keys, so can't have table names included.
    #
    # @param db_config [Configuration]  Configuration class, Hash, or any class with appropriate attr_readers.
    # This can be used with keyword arguments. eg. each_sym { |key1:, key2:, ..., **rest_of_args| do something }
    # @param query [String]  Sql query to send to DB server.
    # @raise [Trilogy] passes on Trilogy errors, freeing the result.
    # @yieldparam [Hash] each result row
    # @note @result and @affected_rows are also set via call to query().
    def self.each_sym(db_config, query, &block)
      self.connect( db_config ) do |sql|
        if block_given?
          sql.each_sym(query, &block)
          return sql  # May be useful to access the affected rows
        else
          return sql.each_sym(query)
        end
      end
    end
  end
end
