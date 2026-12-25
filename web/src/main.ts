import { createApp } from 'vue';
import PrimeVue from 'primevue/config';
import Tooltip from 'primevue/tooltip';
import App from './App.vue';
import { SilicorePreset } from './theme/silicorePreset';
import { applyTheme, loadInitialTheme } from './lib/theme';
import './assets/main.css';

applyTheme(loadInitialTheme(), false);

const app = createApp(App);
app.use(PrimeVue, {
  theme: {
    preset: SilicorePreset,
    options: {
      darkModeSelector: '.dark',
      cssLayer: {
        name: 'primevue',
        order: 'theme, base, primevue',
      },
    },
  },
});
app.directive('tooltip', Tooltip);
app.mount('#app');
