package config

type Config struct {
	App struct {
		Name    string `yaml:"name" env:"APP_NAME"`
		Version string `yaml:"version" env:"APP_VERSION"`
	}

	HTTP     HttpConfig
	Consumer ConsumerConfig
	Postgres PostgresConfig
	Producer ProducerConfig
}

type ConsumerConfig struct {
	Brokers  []string `yaml:"brokers" env:"BROKERS"`
	Topic    string   `yaml:"topic" env:"TOPIC"`
	GroupID  string   `yaml:"group_id" env:"GROUP_ID"`
	MaxRetry int      `yaml:"max_retry" env:"MAX_RETRY"`
}

type PostgresConfig struct {
	ConnectionString string `env:"CONNECTION_STRING"`
}

type ProducerConfig struct {
	Brokers []string `yaml:"brokers" env:"BROKERS"`
	Topic   string   `yaml:"topic" env:"TOPIC"`
}

type HttpConfig struct {
	Host string `yaml:"host" env:"HTTP_HOST"`
	Port string `yaml:"port" env:"HTTP_PORT"`
}