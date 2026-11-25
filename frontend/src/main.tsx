import '@fontsource/lato/400.css';
import '@fontsource/lato/700.css';
import '@fontsource/lato/900.css';
import './styles/tokens.css';
import './styles/app.css';

import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';
import { BrowserRouter, Route, Routes } from 'react-router-dom';

import { AppShell } from './components/AppShell';
import { TaxonomyProvider } from './lib/labels';
import { AlertsPage } from './pages/AlertsPage';
import { DataPage, NotFoundPage } from './pages/DataPage';
import { HomePage } from './pages/HomePage';
import { OverviewDashboard } from './pages/OverviewDashboard';
import { ProductDashboard } from './pages/ProductDashboard';
import { ProductsPage } from './pages/ProductsPage';
import { ReviewDetailPage } from './pages/ReviewDetailPage';
import { ReviewsPage } from './pages/ReviewsPage';

createRoot(document.getElementById('root')!).render(
  <StrictMode>
    <BrowserRouter>
      <TaxonomyProvider>
        <AppShell>
          <Routes>
            <Route path="/" element={<HomePage />} />
            <Route path="/dashboard" element={<OverviewDashboard />} />
            <Route path="/products" element={<ProductsPage />} />
            <Route path="/products/:productUid" element={<ProductDashboard />} />
            <Route path="/reviews" element={<ReviewsPage />} />
            <Route path="/reviews/:reviewUid" element={<ReviewDetailPage />} />
            <Route path="/alerts" element={<AlertsPage />} />
            <Route path="/data" element={<DataPage />} />
            <Route path="*" element={<NotFoundPage />} />
          </Routes>
        </AppShell>
      </TaxonomyProvider>
    </BrowserRouter>
  </StrictMode>,
);
